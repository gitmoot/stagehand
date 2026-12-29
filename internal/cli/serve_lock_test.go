package cli

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

type cliResult struct {
	code      int
	out, errs string
}

func startCLI(t *testing.T, home string, args ...string) chan cliResult {
	ch := make(chan cliResult, 1)
	go func() {
		defer close(ch)
		code, out, errs := runCLI(home, args...)
		ch <- cliResult{code, out, errs}
	}()
	// Join even on an early Fatal, before removing the command's home.
	t.Cleanup(func() { awaitCLI(t, "command cleanup", ch) })
	return ch
}

func awaitCLI(t *testing.T, what string, ch chan cliResult) cliResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(20 * time.Second):
		t.Fatalf("%s did not return", what)
		return cliResult{}
	}
}

// stageGate returns a YAML command and an idempotent release. Callers defer
// release so a failed assertion unblocks the stage before CLI cleanup. Bound
// the wait in the shell too: a killed test binary cannot run its defers.
func stageGate(t *testing.T) (string, func()) {
	t.Helper()
	gate := t.TempDir()
	path := "'" + strings.ReplaceAll(gate, "'", `'\''`) + "'"
	cmd := "n=1200; while [ -d " + path + " ]; do n=$((n-1)); [ $n -gt 0 ] || exit 1; sleep 0.05; done"
	return strconv.Quote(cmd), func() {
		if err := os.Remove(gate); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	}
}

// addGated registers pipeline p, whose first stage runs until release is
// called and whose second needs it, and pipeline q with one short stage.
func addGated(t *testing.T, home string) (release func()) {
	t.Helper()
	dir := t.TempDir()
	cmd, release := stageGate(t)
	for name, stages := range map[string]string{
		"p": "  - {id: first, cmd: " + cmd + "}\n  - {id: second, cmd: 'true', needs: [first]}\n",
		"q": "  - {id: only, cmd: 'true'}\n",
	} {
		path := filepath.Join(dir, name+".yaml")
		os.WriteFile(path, []byte("name: "+name+"\nevents: {max_queued: 5}\nstages:\n"+stages), 0o600)
		if code, _, errs := runCLI(home, "add", path, "--enable"); code != 0 {
			t.Fatal(errs)
		}
	}
	return release
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func awaitFirstStage(t *testing.T, home string) {
	t.Helper()
	eventually(t, "the first stage to start", func() bool {
		_, out, _ := runCLI(home, "show", "1", "--json")
		return strings.Contains(out, `"state": "running"`) && strings.Contains(out, `"attempt": 1`)
	})
}

// startServe runs serve on home until the test ends and returns its log file.
func startServe(t *testing.T, home string) string {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "serve.log")
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	a, err := open(ctx, home, "", f)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- a.serve(ctx, []string{"--status-addr", "127.0.0.1:0", "--poll", "50ms"})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
		a.close()
		f.Close()
	})
	return logPath
}

// waitLog waits until the log at path matches re and returns the match.
func waitLog(t *testing.T, path, re string) (match []string) {
	t.Helper()
	rx := regexp.MustCompile(re)
	eventually(t, "log line "+re, func() bool {
		raw, _ := os.ReadFile(path)
		match = rx.FindStringSubmatch(string(raw))
		return match != nil
	})
	return match
}

// serve starts while a one-off command runs stages (#108): it waits instead
// of exiting, answers /status meanwhile, and no later command gets in before
// it. The holder finishes its running stage, starts no other, and leaves the
// rest of its run to serve, whose result it still reports.
func TestServeTakesOverFromAOneOffCommand(t *testing.T) {
	event := []string{"trigger", "p", "--payload-file", os.DevNull}
	for name, tc := range map[string]struct {
		queue, hold []string
	}{
		"run":        {hold: []string{"run", "p"}},
		"run --wait": {hold: []string{"run", "p", "--wait"}},
		"trigger":    {hold: append(event[:len(event):len(event)], "--wait")},
		"tick":       {queue: event, hold: []string{"tick"}},
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			release := addGated(t, home)
			defer release()
			if tc.queue != nil {
				if r := awaitCLI(t, "queue", startCLI(t, home, tc.queue...)); r.code != 0 {
					t.Fatal(r.errs)
				}
			}
			holder := startCLI(t, home, tc.hold...)
			awaitFirstStage(t, home)

			log := startServe(t, home)
			waitLog(t, log, `waiting for another stagehand command`)
			resp, err := http.Get(waitLog(t, log, `url=(\S+)`)[1])
			if err != nil {
				t.Fatalf("status while serve waits: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status while serve waits: %s", resp.Status)
			}
			if code, _, errs := runCLI(home, "serve"); code != 1 || !strings.Contains(errs, "another stagehand process") {
				t.Errorf("second serve: exit %d, stderr %q; want it refused", code, errs)
			}
			contender := startCLI(t, home, "run", "q", "--wait")
			release()

			h := awaitCLI(t, "the holder", holder)
			if h.code != 0 {
				t.Errorf("holder: exit %d\n%s%s", h.code, h.out, h.errs)
			}
			// tick makes one pass; the others report their run's result.
			if name != "tick" && !strings.Contains(h.out, "succeeded") {
				t.Errorf("the holder did not report the run's result: %q", h.out)
			}
			if r := awaitCLI(t, "run q --wait", contender); r.code != 0 {
				t.Errorf("run q: exit %d\n%s", r.code, r.errs)
			}
			waitLog(t, log, `msg="run succeeded" run=1 `)
			raw, _ := os.ReadFile(log)
			for _, stage := range []string{"second", "only"} {
				if !regexp.MustCompile(`msg="stage started" run=\d+ stage=` + stage + ` `).Match(raw) {
					t.Errorf("serve did not run stage %s:\n%s", stage, raw)
				}
			}
			if regexp.MustCompile(`stage=first |recovered interrupted`).Match(raw) {
				t.Errorf("the first stage was cut or run again:\n%s", raw)
			}
		})
	}
}

// A serve stopped while it waits for the lock ends cleanly and gives up its
// claim, so the holder runs the rest of its stages itself.
func TestServeStoppedWhileWaitingReleasesItsClaim(t *testing.T) {
	home := t.TempDir()
	release := addGated(t, home)
	defer release()
	holder := startCLI(t, home, "run", "p")
	awaitFirstStage(t, home)
	t.Run("serve", func(t *testing.T) {
		waitLog(t, startServe(t, home), `waiting for another stagehand command`)
	})
	release()
	if r := awaitCLI(t, "run p", holder); r.code != 0 {
		t.Errorf("run p: exit %d\n%s%s", r.code, r.out, r.errs)
	}
}
