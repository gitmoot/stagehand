package engine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/gitmoot/stagehand/internal/agentexec"
	"github.com/gitmoot/stagehand/internal/shellexec"
	"github.com/gitmoot/stagehand/internal/spec"
)

// answering is an agent that answers with its first input file.
type answering struct{ got string }

func (a *answering) Run(_ context.Context, req agentexec.Request, onLine func([]byte)) (int, error) {
	a.got = string(req.Files["facts.json"])
	onLine([]byte(`{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"{\"seen\":true}"}],"usage":{"input":1,"output":1,"cost":{"total":0.1}}}}`))
	onLine([]byte(`{"type":"agent_end","isTerminal":true}`))
	return 0, nil
}

// A pipeline with a user (#135): its shell stages run as that account and
// reach their own run only, across a retry, an agent stage, a resume and the
// deletion of the run's files.
func TestAccountReachesOnlyItsOwnRun(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root")
	}
	acct, err := lookupAccount("nobody")
	if err != nil {
		t.Fatal(err)
	}
	// The runner may be in groups the stages must not inherit.
	had, err := syscall.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Setgroups([]int{0, 1}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Setgroups(had) })
	h := newHarness(t, nil)
	// The way to the home is passable, as /var/lib is.
	if err := os.Chmod(filepath.Dir(h.eng.Home), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(h.eng.Home, 0o755); err != nil {
		t.Fatal(err)
	}
	agent := &answering{}
	h.eng.Executors[spec.KindShell] = shellexec.Executor{}
	h.eng.Executors[spec.KindAgent] = agentexec.Executor{Backend: agent}
	h.eng.BaseEnv = []string{"PATH=/usr/bin:/bin", "HOME=/root"}

	// What the stage must not read: a file and a folder left open in the
	// home, and another run's work.
	backup := filepath.Join(h.eng.Home, "stagehand.db.pre-1")
	kept := filepath.Join(h.eng.Home, "kept", "file")
	other := filepath.Join(h.eng.RunDir(999), "work", "secret")
	for _, p := range []string{filepath.Dir(kept), filepath.Dir(other)} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{backup, kept, other} {
		if err := os.WriteFile(p, []byte("secret"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Whatever the umask is.
	for p, mode := range map[string]os.FileMode{
		backup: 0o644, kept: 0o644, other: 0o644, filepath.Dir(kept): 0o755, filepath.Dir(other): 0o755,
		h.eng.RunDir(999): 0o700, // as the engine makes it
	} {
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
	}
	h.add(fmt.Sprintf(`name: ev
user: nobody
events: {max_queued: 3}
stages:
  - id: prepare
    retry: 1
    cmd: |
      set -e
      cd "$STAGEHAND_WORK"
      echo again >> tries
      test "$(wc -l < tries)" = 2
      for p in %q %q %q %q "$(dirname "$STAGEHAND_WORK")/logs" %q %q; do
        if ls "$p" >/dev/null 2>&1 && { test -d "$p" || cat "$p" >/dev/null 2>&1; }; then echo "reads $p" >> reads; fi
      done
      # A session of its own, so no terminal of the runner's.
      test "$(cut -d' ' -f6 /proc/$$/stat)" = $$
      echo "from a command" > /dev/stdout
      printf '{"id":"%%s","home":"%%s","event":"%%s"}' "$(id -u):$(id -g):$(id -G)" "$HOME" "$(cat "$STAGEHAND_EVENT_FILE")" > facts.json
      echo changed >> "$STAGEHAND_EVENT_FILE"
  - {id: ask, needs: [prepare], agent: omp, prompt: x, inputs: [facts.json], output: answer.json, tools: [read], max_cost: 1, timeout: 1m}
  - id: record
    needs: [ask]
    cmd: |
      cat "$STAGEHAND_WORK/answer.json" "$STAGEHAND_EVENT_FILE" > "$STAGEHAND_WORK/copy"
      test "$STAGEHAND_ATTEMPT" = 2 || echo '{"decision":"blocked","needs":["a person"]}' > "$STAGEHAND_RESULT"
`, h.eng.Home, h.eng.RunDir(999), backup, kept, other, h.eng.payloadDir()), true)
	if _, err := h.trigger("mail-1", "hello"); err != nil {
		t.Fatal(err)
	}
	h.drain()

	ctx := context.Background()
	runs, err := h.eng.Runs(ctx, "ev", 1)
	if err != nil || len(runs) != 1 {
		t.Fatalf("%d runs, %v", len(runs), err)
	}
	run := runs[0]
	d, err := h.eng.Run(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	log, _ := os.ReadFile(filepath.Join(h.eng.RunDir(run.ID), "logs", "prepare.2.log"))
	assertStates(t, d, map[string]string{"prepare": "succeeded", "ask": "succeeded", "record": "blocked"})
	if !strings.Contains(string(log), "from a command") {
		t.Errorf("a command cannot write to /dev/stdout: %q", log)
	}
	id := fmt.Sprintf("%d:%d:%d", acct.UID, acct.GID, acct.GID)
	if want := fmt.Sprintf(`{"id":%q,"home":%q,"event":"hello"}`, id, acct.Home); agent.got != want {
		t.Errorf("the agent got %s, want %s", agent.got, want)
	}
	work := filepath.Join(h.eng.RunDir(run.ID), "work")
	if reads, err := os.ReadFile(filepath.Join(work, "reads")); err == nil {
		t.Errorf("the account reaches what is not its own:\n%s", reads)
	}
	if info, err := os.Stat(h.eng.Home); err != nil || info.Mode().Perm() != 0o711 {
		t.Errorf("the home is %v, %v", info.Mode(), err)
	}
	// Another account in the same group gets nothing; the account itself does.
	for uid, want := range map[uint32]bool{acct.UID: true, acct.UID - 1: false} {
		cmd := exec.Command("/bin/cat", filepath.Join(h.eng.RunDir(run.ID), "event"))
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: acct.GID}}
		if out, err := cmd.Output(); (err == nil) != want {
			t.Errorf("uid %d reads the event: %q, %v; want %v", uid, out, err, want)
		}
	}
	if got, err := os.ReadFile(filepath.Join(work, "copy")); err != nil || !strings.HasSuffix(string(got), "hello") || !strings.Contains(string(got), "seen") {
		t.Errorf("the last stage read %q, %v", got, err)
	}

	if _, err := h.eng.Resume(ctx, run.ID, ""); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d, err = h.eng.Run(ctx, run.ID); err != nil {
		t.Fatal(err)
	}
	assertStates(t, d, map[string]string{"record": "succeeded"})
	if _, err := os.Stat(h.eng.RunDir(run.ID)); !os.IsNotExist(err) {
		t.Errorf("the run's folder is still there: %v", err)
	}
	if left, err := os.ReadDir(h.eng.payloadDir()); err != nil || len(left) != 0 {
		t.Errorf("payloads left: %v, %v", left, err)
	}
}

// Without a user nothing about the home changes.
func TestNoAccountLeavesTheHomeClosed(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"ok"}})
	if err := os.Chmod(h.eng.Home, 0o700); err != nil {
		t.Fatal(err)
	}
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	id := h.start("p")
	h.runToEnd(id)
	for _, dir := range []string{h.eng.Home, filepath.Join(h.eng.Home, "runs"), h.eng.RunDir(id), filepath.Join(h.eng.RunDir(id), "work")} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o700 || int(info.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
			t.Errorf("%s is %v", dir, info.Mode())
		}
	}
}

func TestAccountIsCheckedWhenThePipelineIsAdded(t *testing.T) {
	h := newHarness(t, nil)
	cases := map[string]string{"root": "is root", "no-such-account": "unknown user"}
	if os.Geteuid() != 0 {
		cases = map[string]string{"nobody": "runs as root"}
	}
	for name, want := range cases {
		_, err := h.eng.AddPipeline(context.Background(), []byte("name: p\nuser: "+name+"\nstages:\n  - {id: a, cmd: x}\n"), "/src", false, true)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("user %s: %v, want %q", name, err, want)
		}
	}
	if ps, err := h.eng.Store.ListPipelines(context.Background()); err != nil || len(ps) != 0 {
		t.Errorf("a refused pipeline was stored: %v, %v", ps, err)
	}
}
