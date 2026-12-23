package shellexec

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
)

func job(t *testing.T, cmd string) stage.Job {
	t.Helper()
	dir := t.TempDir()
	return stage.Job{
		Stage:      spec.Stage{ID: "s", Cmd: cmd},
		WorkDir:    dir,
		LogPath:    filepath.Join(dir, "s.log"),
		ResultPath: filepath.Join(dir, "result.json"),
		Env:        []string{"PATH=/usr/bin:/bin", "STAGEHAND_RESULT=" + filepath.Join(dir, "result.json"), "ONLY=me"},
	}
}

func TestExitCodeDecidesOutcome(t *testing.T) {
	res := Executor{}.Execute(context.Background(), job(t, "echo nope >&2; exit 4"))
	if res.Outcome != stage.Failed || res.ExitCode == nil || *res.ExitCode != 4 {
		t.Fatalf("got %+v, want failed exit 4", res)
	}
	if !strings.Contains(res.Summary, "nope") {
		t.Errorf("summary %q does not carry the last log line", res.Summary)
	}
	res = Executor{}.Execute(context.Background(), job(t, "true"))
	if res.Outcome != stage.Succeeded || *res.ExitCode != 0 {
		t.Fatalf("got %+v, want succeeded", res)
	}
}

func TestEnvironmentIsNotInherited(t *testing.T) {
	t.Setenv("STAGEHAND_TEST_PARENT_SECRET", "leak")
	j := job(t, `env > "$PWD/env.txt"`)
	if res := (Executor{}).Execute(context.Background(), j); res.Outcome != stage.Succeeded {
		t.Fatalf("%+v", res)
	}
	raw, _ := os.ReadFile(filepath.Join(j.WorkDir, "env.txt"))
	if strings.Contains(string(raw), "STAGEHAND_TEST_PARENT_SECRET") {
		t.Error("parent environment leaked into the stage")
	}
	if !strings.Contains(string(raw), "ONLY=me") {
		t.Error("stage environment missing")
	}
}

func TestResultFileCanBlock(t *testing.T) {
	j := job(t, `printf '{"decision":"blocked","summary":"waiting","needs":["rows"]}' > "$STAGEHAND_RESULT"`)
	res := Executor{}.Execute(context.Background(), j)
	if res.Outcome != stage.Blocked || res.Summary != "waiting" || len(res.Needs) != 1 {
		t.Fatalf("got %+v, want blocked with needs", res)
	}
}

func TestInvalidResultFileFails(t *testing.T) {
	for _, body := range []string{`not json`, `{"decision":"maybe"}`, `{"decison":"blocked"}`} {
		j := job(t, "cat > \"$STAGEHAND_RESULT\" <<'EOF'\n"+body+"\nEOF")
		if res := (Executor{}).Execute(context.Background(), j); res.Outcome != stage.Failed {
			t.Errorf("result %q: got %+v, want failed", body, res)
		}
	}
}

// #70: a succeeding result file may name stages to skip; any other decision
// with a skip list fails instead of dropping it.
func TestResultFileSkipOnlyWithSuccess70(t *testing.T) {
	for body, want := range map[string]stage.Outcome{
		`{"skip":["brief-2"]}`:                             stage.Succeeded,
		`{"decision":"succeeded","skip":["brief-2"]}`:      stage.Succeeded,
		`{"decision":"blocked","skip":["brief-2"]}`:        stage.Failed,
		`{"decision":"failed","summary":"x","skip":["b"]}`: stage.Failed,
		`{"decision":"blocked","skip":[]}`:                 stage.Failed,
		`{"decision":"blocked","skip":null}`:               stage.Failed,
		`{"skip":null}`:                                    stage.Failed,
		`{"skip":"brief-2"}`:                               stage.Failed,
		`{"skip":[1]}`:                                     stage.Failed,
		`{"skip":["brief-2",null]}`:                        stage.Failed,
		`{"skip":["brief-2","x"],"skip":[null]}`:           stage.Failed,
		`{"skip":["x","y"],"skip":["brief-2"]}`:            stage.Succeeded,
	} {
		j := job(t, "cat > \"$STAGEHAND_RESULT\" <<'EOF'\n"+body+"\nEOF")
		res := Executor{}.Execute(context.Background(), j)
		if res.Outcome != want {
			t.Errorf("result %s: got %+v, want %s", body, res, want)
		}
		if want == stage.Succeeded && !slices.Equal(res.Skip, []string{"brief-2"}) {
			t.Errorf("result %s: skip %v, want [brief-2]", body, res.Skip)
		}
	}
}

func TestTimeoutKillsTheWholeGroup(t *testing.T) {
	j := job(t, `sleep 60 & echo $! > "$PWD/child.pid"; wait`)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	res := Executor{}.Execute(ctx, j)
	if res.Outcome != stage.Failed || !strings.Contains(res.Summary, "timed out") {
		t.Fatalf("got %+v, want timed out", res)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("timeout took too long")
	}
	raw, err := os.ReadFile(filepath.Join(j.WorkDir, "child.pid"))
	if err != nil {
		t.Fatal(err)
	}
	pid := 0
	for _, c := range strings.TrimSpace(string(raw)) {
		pid = pid*10 + int(c-'0')
	}
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(pid, 0); err == nil {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		t.Fatalf("background child %d survived the timeout", pid)
	}
}

func TestCleanupKillsRecordedGroupOnly(t *testing.T) {
	tracked := make(chan string, 1)
	j := job(t, "sleep 60")
	j.Track = func(r string) error { tracked <- r; return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan stage.Result)
	go func() { done <- Executor{}.Execute(ctx, j) }()
	var resource string
	select {
	case resource = <-tracked:
	case <-time.After(5 * time.Second):
		t.Fatal("process was not tracked")
	}
	if !strings.HasPrefix(resource, "process:") {
		t.Fatalf("resource %q", resource)
	}
	// A resource whose start time does not match must be left alone.
	pidPart := strings.TrimPrefix(resource, "process:")
	pidText, _, _ := strings.Cut(pidPart, "@")
	if done, err := (Executor{}).Cleanup(context.Background(), "process:"+pidText+"@1"); err != nil || !done {
		t.Fatalf("mismatched start time: done=%v err=%v; a reused pid means the group is already gone", done, err)
	}
	select {
	case <-done:
		t.Fatal("cleanup killed a group whose start time did not match")
	case <-time.After(200 * time.Millisecond):
	}
	if done, err := (Executor{}).Cleanup(context.Background(), resource); err != nil || !done {
		t.Fatalf("done=%v err=%v", done, err)
	}
	select {
	case res := <-done:
		if res.Outcome != stage.Failed {
			t.Errorf("got %+v", res)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("cleanup did not kill the recorded group")
	}
	cancel()
}

// The command must not run until its process group is durably recorded, and
// a cancel during a slow record must still stop the stage.
func TestCommandWaitsForTrackingAndCancelStillWorks(t *testing.T) {
	j := job(t, `touch "$PWD/ran"`)
	release := make(chan struct{})
	j.Track = func(string) error { <-release; return nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan stage.Result, 1)
	go func() { done <- Executor{}.Execute(ctx, j) }()
	time.Sleep(300 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(j.WorkDir, "ran")); err == nil {
		t.Fatal("command ran before its process group was recorded")
	}
	cancel()
	select {
	case res := <-done:
		if res.Outcome != stage.Failed {
			t.Errorf("%+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not interrupt a stuck record")
	}
	close(release)
	if _, err := os.Stat(filepath.Join(j.WorkDir, "ran")); err == nil {
		t.Fatal("command ran although recording never finished")
	}
}

// #72, #74: the skip field decodes exactly when it is a JSON list of strings;
// a present field is non-nil, even empty. Null, a null item and every other
// value are refused. Seeded so a failure reproduces.
func TestSkipListDecodesOnlyAListOfStrings72(t *testing.T) {
	r := rand.New(rand.NewPCG(72, 2026))
	var gen func(depth int) any
	gen = func(depth int) any {
		switch k := r.IntN(7); {
		case k == 0:
			return nil
		case k == 1:
			return r.IntN(2) == 0
		case k == 2:
			return r.Float64() * 100
		case k == 3:
			return []string{"", "brief-2", "a b", "\u00e9", "[", "null"}[r.IntN(6)]
		case k == 4 && depth < 3:
			obj := map[string]any{}
			for range r.IntN(3) {
				obj[[]string{"a", "skip", "0"}[r.IntN(3)]] = gen(depth + 1)
			}
			return obj
		default:
			list := []any{}
			for range r.IntN(4) {
				if depth < 3 && r.IntN(3) == 0 {
					list = append(list, gen(depth+1))
				} else {
					list = append(list, []string{"o1", "", "x"}[r.IntN(3)])
				}
			}
			return list
		}
	}
	for i := range 400 {
		v := gen(0)
		raw, err := json.Marshal(map[string]any{"skip": v})
		if err != nil {
			t.Fatal(err)
		}
		var want []string
		ok := false
		if list, isList := v.([]any); isList {
			ok = true
			want = []string{}
			for _, item := range list {
				switch s := item.(type) {
				case string:
					want = append(want, s)
				default:
					ok = false
				}
			}
		}
		var rf ResultFile
		err = json.Unmarshal(raw, &rf)
		switch {
		case ok && (err != nil || rf.Skip == nil || !slices.Equal([]string(rf.Skip), want)):
			t.Fatalf("case %d %s: got %q (nil %v) err=%v, want %q", i, raw, rf.Skip, rf.Skip == nil, err, want)
		case !ok && !errors.Is(err, errSkipList):
			t.Fatalf("case %d %s: got %q err=%v, want refused", i, raw, rf.Skip, err)
		}
	}
	var absent ResultFile
	if err := json.Unmarshal([]byte(`{"decision":"succeeded"}`), &absent); err != nil || absent.Skip != nil {
		t.Fatalf("absent skip: %q err=%v, want nil", absent.Skip, err)
	}
}

// The runner reads the result file with its own rights, so a stage that runs
// as another account must not be able to point it at a file of the host, block
// the runner with a pipe, or fill its memory (#135).
func TestResultMustBeASmallRegularFile(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "outside.json")
	if err := os.WriteFile(outside, []byte(`{"summary":"from outside"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ cmd, want string }{
		"symlink":   {`ln -s ` + outside + ` "$STAGEHAND_RESULT"`, "regular file"},
		"pipe":      {`mkfifo "$STAGEHAND_RESULT"`, "regular file"},
		"too large": {`truncate -s 1048577 "$STAGEHAND_RESULT"`, "larger than"},
	} {
		done := make(chan stage.Result, 1)
		go func() { done <- Executor{}.Execute(context.Background(), job(t, tc.cmd)) }()
		select {
		case res := <-done:
			if res.Outcome != stage.Failed || !strings.Contains(res.Summary, tc.want) {
				t.Errorf("%s: %s (%s); want it refused", name, res.Outcome, res.Summary)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the runner hangs on the result file", name)
		}
	}
}
