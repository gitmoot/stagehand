package agentexec

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gitmoot/stagehand/internal/stage"
)

// omp starts in a stage with web: false only when sandboxd says the VM has no
// internet, and the VM is destroyed either way.
func TestSandboxdStartsANoWebStageOnlyWhenConfirmed163(t *testing.T) {
	for _, c := range []struct {
		name      string
		web       *bool
		internet  string
		getStatus int
		summary   string // "" if the stage runs
	}{
		{name: "confirmed", web: ptr(false), internet: "false"},
		{name: "open", web: ptr(false), internet: "true", summary: "sandboxd does not confirm"},
		{name: "field missing", web: ptr(false), summary: "sandboxd does not confirm"},
		{name: "null", web: ptr(false), internet: "null", summary: "sandboxd does not confirm"},
		{name: "text", web: ptr(false), internet: `"false"`, summary: "could not confirm"},
		{name: "no answer", web: ptr(false), internet: "false", getStatus: 503, summary: "could not confirm"},
		{name: "left out", getStatus: 500},
		{name: "web true", web: ptr(true), getStatus: 500},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, be, _ := newFake(t)
			f.internet, f.getStatus = c.internet, c.getStatus
			f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
			job := newJob(t, 1)
			job.Stage.Web = c.web
			res := Executor{Backend: be}.Execute(context.Background(), job)
			if c.summary == "" && res.Outcome != stage.Succeeded {
				t.Errorf("%s: %s, want succeeded", res.Outcome, res.Summary)
			}
			if c.summary != "" && (res.Outcome != stage.Failed || !strings.Contains(res.Summary, c.summary)) {
				t.Errorf("%s: %s, want failed with %q", res.Outcome, res.Summary, c.summary)
			}
			if started := f.ompStreams > 0; started != (c.summary == "") {
				t.Errorf("omp started: %v", started)
			}
			if c.summary != "" && len(f.execs) > 0 {
				t.Errorf("%d commands ran in the VM", len(f.execs))
			}
			if n := f.liveCount(); n != 0 {
				t.Errorf("%d VMs left", n)
			}
			got, sent := f.created[0]["allow_internet_access"]
			if want := c.web != nil && !*c.web; sent != want || (sent && got != false) {
				t.Errorf("create carried allow_internet_access: %v (sent %v)", got, sent)
			}
		})
	}
}

// The local executor cannot take the network away.
func TestLocalRefusesNoWeb163(t *testing.T) {
	ran := filepath.Join(t.TempDir(), "ran")
	bin := fakeOmp(t, "touch "+ran)
	job := newJob(t, 1)
	job.Stage.Web = ptr(false)
	res := Executor{Backend: Local{Omp: bin, Dir: t.TempDir()}}.Execute(context.Background(), job)
	if res.Outcome != stage.Failed || !strings.Contains(res.Summary, "web: false needs the sandboxd executor") {
		t.Errorf("%s: %s", res.Outcome, res.Summary)
	}
	if _, err := os.Stat(ran); err == nil {
		t.Error("omp ran")
	}
}
