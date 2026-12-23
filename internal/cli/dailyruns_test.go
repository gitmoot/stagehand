package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/store"
)

// A pipeline that has used its max_runs_per_day has nothing to wait for
// today: neither command may hold the home's lock until midnight (#120).
func TestCommandsDoNotWaitForTheNextDay120(t *testing.T) {
	if now := time.Now().UTC(); now.Add(time.Minute).Day() != now.Day() {
		t.Skip("too close to midnight UTC")
	}
	for name, c := range map[string]struct {
		trigger string // spec lines that start runs
		args    []string
		code    int
		stderr  string
	}{
		"tick with a due schedule": {"schedule: {interval: 1h}", []string{"tick"}, 0, ""},
		"tick with a queued event": {"events: {max_queued: 3}", []string{"tick"}, 0, ""},
		"trigger --wait":           {"events: {max_queued: 3}", []string{"trigger", "p", "--payload-file", "/dev/null", "--wait"}, 75, "stays queued"},
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			file := filepath.Join(home, "p.yaml")
			if err := os.WriteFile(file, []byte("name: p\nmax_runs_per_day: 1\n"+c.trigger+"\nstages:\n  - {id: a, cmd: 'true'}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, args := range [][]string{{"add", file, "--enable"}, {"run", "p"}} {
				if code, _, errs := runCLI(home, args...); code != 0 {
					t.Fatalf("%v: %s", args, errs)
				}
			}
			if strings.HasPrefix(c.trigger, "events") {
				if code, _, errs := runCLI(home, "trigger", "p", "--payload-file", "/dev/null"); code != 0 {
					t.Fatal(errs)
				}
			} else {
				ctx := context.Background()
				s, err := store.Open(ctx, filepath.Join(home, "stagehand.db"))
				if err != nil {
					t.Fatal(err)
				}
				p, err := s.GetPipeline(ctx, "p")
				if err != nil {
					t.Fatal(err)
				}
				due := time.Now().Add(-time.Minute)
				p.NextDueAt = &due
				if err := s.UpdatePipeline(ctx, p); err != nil {
					t.Fatal(err)
				}
				s.Close()
			}
			type result struct {
				code int
				errs string
			}
			done := make(chan result, 1)
			go func() {
				code, _, errs := runCLI(home, c.args...)
				done <- result{code, errs}
			}()
			select {
			case r := <-done:
				if r.code != c.code || !strings.Contains(r.errs, c.stderr) {
					t.Errorf("exit %d, %q; want %d, %q", r.code, r.errs, c.code, c.stderr)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("still waiting")
			}
			_, out, _ := runCLI(home, "runs", "p", "--json")
			var runs []struct{ ID int64 }
			if err := json.Unmarshal([]byte(out), &runs); err != nil || len(runs) != 1 {
				t.Errorf("runs %s, %v; want the first only", out, err)
			}
		})
	}
}
