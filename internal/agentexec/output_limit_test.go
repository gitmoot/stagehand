package agentexec

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gitmoot/stagehand/internal/modelgw"
	"github.com/gitmoot/stagehand/internal/stage"
)

// max_output_tokens tells omp the limit, and a call that still asks for more
// is not sent and fails the stage (#139).
func TestSandboxdHoldsMaxOutputTokens139(t *testing.T) {
	for _, c := range []struct {
		name    string
		limit   *int
		asked   int
		sent    int
		outcome stage.Outcome
		summary string
		models  string
	}{
		{"within", ptr(4096), 4096, 1, stage.Succeeded, "wrote decisions.json", "providers:\n  anthropic:\n    modelOverrides:\n      \"claude-opus-5-6\":\n        maxTokens: 4096\n"},
		{"omp asks for more", ptr(4096), 128000, 0, stage.Failed, "over max_output_tokens: omp asked for 128000 output tokens, the limit is 4096", "providers:\n  anthropic:\n    modelOverrides:\n      \"claude-opus-5-6\":\n        maxTokens: 4096\n"},
		{"no limit", nil, 128000, 1, stage.Succeeded, "wrote decisions.json", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, be, addr := newFake(t)
			f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
			sent := 0
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { sent++ }))
			t.Cleanup(up.Close)
			gw, err := modelgw.NewGateway(addr, up.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			be.Gateway = gw
			f.ompHook = func(env map[string]any) {
				req, _ := http.NewRequest("POST", "http://"+addr+"/v1/messages", strings.NewReader(fmt.Sprintf(`{"max_tokens": %d}`, c.asked)))
				req.Header.Set("X-Api-Key", fmt.Sprint(env["ANTHROPIC_API_KEY"]))
				if resp, err := http.DefaultClient.Do(req); err != nil {
					t.Error(err)
				} else {
					resp.Body.Close()
				}
			}
			job := newJob(t, 1)
			job.Stage.Model, job.Stage.MaxOutputTokens = "anthropic/claude-opus-5-6", c.limit
			res := Executor{Backend: be}.Execute(context.Background(), job)
			if res.Outcome != c.outcome || !strings.HasPrefix(res.Summary, c.summary) {
				t.Errorf("%s: %s; want %s: %s", res.Outcome, res.Summary, c.outcome, c.summary)
			}
			if sent != c.sent {
				t.Errorf("%d calls reached the model, want %d", sent, c.sent)
			}
			if got := f.uploads["/home/user/.stagehand/agent/models.yml"]; got != c.models {
				t.Errorf("models.yml %q, want %q", got, c.models)
			}
		})
	}
}

// The local executor cannot check omp's calls, so it must not run a stage
// that relies on the limit.
func TestLocalRefusesMaxOutputTokens139(t *testing.T) {
	ran := filepath.Join(t.TempDir(), "ran")
	bin := fakeOmp(t, "touch "+ran)
	job := newJob(t, 1)
	job.Stage.MaxOutputTokens = ptr(4096)
	res := Executor{Backend: Local{Omp: bin, Dir: t.TempDir()}}.Execute(context.Background(), job)
	if res.Outcome != stage.Failed || !strings.Contains(res.Summary, "max_output_tokens needs the sandboxd executor") {
		t.Errorf("%s: %s", res.Outcome, res.Summary)
	}
	if _, err := os.Stat(ran); err == nil {
		t.Error("omp ran without its output limit")
	}
}
