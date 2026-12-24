package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
	"github.com/gitmoot/stagehand/internal/store"
)

// fakeExec runs stages by id: each call pops the next scripted behaviour for
// the stage (the last one repeats). A behaviour of "hang" waits for ctx.
type fakeExec struct {
	mu      sync.Mutex
	script  map[string][]string
	calls   []string
	cleaned []string
	started chan string
	// cleanupFails makes the next N Cleanup calls fail.
	cleanupFails int
	// cleanupHangs makes Cleanup calls answer only when their ctx ends.
	cleanupHangs bool
	// keepResource skips Release, as if confirming the cleanup failed.
	keepResource bool
	// release ends "fail-later" (then fails) and "ok-later" (then succeeds)
	// steps.
	release chan struct{}
	// stepFor, if set, picks the step for a job (by run identity, not
	// arrival order); "" falls back to the script.
	stepFor func(stage.Job) string
}

func (f *fakeExec) Execute(ctx context.Context, job stage.Job) stage.Result {
	f.mu.Lock()
	id := job.Stage.ID
	f.calls = append(f.calls, id)
	steps := f.script[id]
	step := "ok"
	if len(steps) > 0 {
		step = steps[0]
		if len(steps) > 1 {
			f.script[id] = steps[1:]
		}
	}
	f.mu.Unlock()
	if f.stepFor != nil {
		if s := f.stepFor(job); s != "" {
			step = s
		}
	}
	if job.Track != nil {
		_ = job.Track("fake:" + id)
		defer func() {
			if !f.keepResource {
				job.Release("fake:" + id)
			}
		}()
	}
	if f.started != nil {
		f.started <- id
	}
	code := 0
	if names, ok := strings.CutPrefix(step, "skip:"); ok {
		return stage.Result{Outcome: stage.Succeeded, ExitCode: &code, Cost: 0.5, Skip: strings.Split(names, ",")}
	}
	switch step {
	case "ok":
		return stage.Result{Outcome: stage.Succeeded, ExitCode: &code, Cost: 0.5}
	case "fail":
		code = 1
		return stage.Result{Outcome: stage.Failed, ExitCode: &code, Summary: "boom"}
	case "blocked":
		return stage.Result{Outcome: stage.Blocked, ExitCode: &code, Summary: "needs input", Needs: []string{"owner decision"}}
	case "hang":
		<-ctx.Done()
		return stage.Result{Outcome: stage.Failed, Summary: "stopped"}
	case "fail-later":
		select {
		case <-f.release:
		case <-ctx.Done():
		}
		code = 1
		return stage.Result{Outcome: stage.Failed, ExitCode: &code, Summary: "boom"}
	case "ok-later":
		select {
		case <-f.release:
			return stage.Result{Outcome: stage.Succeeded, ExitCode: &code}
		case <-ctx.Done():
			return stage.Result{Outcome: stage.Failed, Summary: "stopped"}
		}
	case "limit-short": // within the default usage_limit_wait (2m)
		return stage.Result{Outcome: stage.Limited, Summary: "usage limit (retry after 1m0s): 429", RetryAfter: time.Minute}
	case "defer-soon": // as defer, with a retry due in 50ms
		return stage.Result{Outcome: stage.Deferred, Summary: "not started, retry after 50ms: sandboxd is draining before a restart", RetryAfter: 50 * time.Millisecond}
	case "defer": // the backend started nothing (sandboxd draining)
		return stage.Result{Outcome: stage.Deferred, Summary: "not started, retry after 30s: sandboxd is draining before a restart", RetryAfter: 30 * time.Second}
	case "limit-long":
		return stage.Result{Outcome: stage.Limited, Summary: "usage limit (retry after 5h0m0s): 429", RetryAfter: 5 * time.Hour}
	}
	panic("unknown step " + step)
}

func (f *fakeExec) Cleanup(ctx context.Context, resource string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleaned = append(f.cleaned, resource)
	if f.cleanupHangs {
		f.mu.Unlock()
		<-ctx.Done()
		f.mu.Lock()
		return false, ctx.Err()
	}
	if f.cleanupFails > 0 {
		f.cleanupFails--
		return false, errors.New("sandboxd unavailable")
	}
	return true, nil
}

func (f *fakeExec) callCount(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == id {
			n++
		}
	}
	return n
}

type harness struct {
	t   *testing.T
	eng *Engine
	ex  *fakeExec
	now time.Time
}

func newHarness(t *testing.T, script map[string][]string) *harness {
	t.Helper()
	home := t.TempDir()
	st, err := store.Open(context.Background(), filepath.Join(home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	ex := &fakeExec{script: script}
	h := &harness{t: t, ex: ex, now: time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)}
	h.eng = New(st, home, map[spec.Kind]stage.Executor{spec.KindShell: ex}, nil, nil)
	h.eng.Now = func() time.Time { return h.now }
	h.eng.Jitter = func(max time.Duration) time.Duration { return max / 2 }
	h.eng.Poll = 10 * time.Millisecond
	return h
}

func (h *harness) add(yaml string, enable bool) {
	h.t.Helper()
	if _, err := h.eng.AddPipeline(context.Background(), []byte(yaml), "/src", true, enable); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) runToEnd(id int64) RunDetail {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{id: true}, UntilIdle: true}); err != nil {
		h.t.Fatal(err)
	}
	d, err := h.eng.Run(context.Background(), id)
	if err != nil {
		h.t.Fatal(err)
	}
	return d
}

func (h *harness) start(name string) int64 {
	h.t.Helper()
	id, err := h.eng.StartRun(context.Background(), name, "manual")
	if err != nil {
		h.t.Fatal(err)
	}
	return id
}

func states(d RunDetail) map[string]string {
	out := map[string]string{}
	for _, s := range d.Stages {
		out[s.ID] = s.State
	}
	return out
}

func assertStates(t *testing.T, d RunDetail, want map[string]string) {
	t.Helper()
	got := states(d)
	for id, w := range want {
		if got[id] != w {
			t.Errorf("stage %s: state %q, want %q (all: %v)", id, got[id], w, got)
		}
	}
}

const diamond = `
name: p
stages:
  - {id: a, cmd: x}
  - {id: b, cmd: x, needs: [a]}
  - {id: c, cmd: x, needs: [a]}
  - {id: d, cmd: x, needs: [b, c]}
  - {id: e, cmd: x}
`

func TestRunSucceedsWhenEveryStageSucceeds(t *testing.T) {
	h := newHarness(t, nil)
	h.add(diamond, false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run state %s, want succeeded", d.State)
	}
	if d.Cost != 2.5 {
		t.Errorf("run cost %v, want 2.5 (5 stages x 0.5)", d.Cost)
	}
	// d must run after both b and c.
	calls := h.ex.calls
	if slices.Index(calls, "d") < max(slices.Index(calls, "b"), slices.Index(calls, "c")) {
		t.Errorf("d ran before its needs: %v", calls)
	}
}

func TestFailedStageParksRunAndSkipsOnlyDependents(t *testing.T) {
	h := newHarness(t, map[string][]string{"b": {"fail"}})
	h.add(diamond, false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunFailed || d.HaltStage != "b" {
		t.Fatalf("run %s halted at %q, want failed at b", d.State, d.HaltStage)
	}
	assertStates(t, d, map[string]string{"a": "succeeded", "b": "failed", "c": "succeeded", "d": "skipped", "e": "succeeded"})
	if h.ex.callCount("d") != 0 {
		t.Error("d ran although b failed")
	}
}

func TestRetryReRunsFailedStageWithinBudget(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail", "fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 2}\n  - {id: b, cmd: x, needs: [a]}\n", false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s, want succeeded after retries", d.State)
	}
	if n := len(d.Stages[0].Attempts); n != 3 {
		t.Errorf("a has %d attempts, want 3", n)
	}

	h2 := newHarness(t, map[string][]string{"a": {"fail"}})
	h2.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 1}\n", false)
	d2 := h2.runToEnd(h2.start("p"))
	if d2.State != store.RunFailed || len(d2.Stages[0].Attempts) != 2 {
		t.Fatalf("exhausted retry: run %s with %d attempts, want failed with 2", d2.State, len(d2.Stages[0].Attempts))
	}
}

func TestResumeGetsAFreshRetryBudget(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail", "fail", "fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 1}\n", false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed {
		t.Fatalf("first pass %s, want failed", d.State)
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d := h.runToEnd(id)
	// attempt 3 fails, attempt 4 (the resume's one retry) succeeds.
	if d.State != store.RunSucceeded || len(d.Stages[0].Attempts) != 4 {
		t.Fatalf("after resume: %s with %d attempts, want succeeded with 4", d.State, len(d.Stages[0].Attempts))
	}
}

func TestBlockedStageParksRunWithNeeds(t *testing.T) {
	h := newHarness(t, map[string][]string{"b": {"blocked", "ok"}})
	h.add(diamond, false)
	id := h.start("p")
	d := h.runToEnd(id)
	if d.State != store.RunBlocked || d.HaltStage != "b" {
		t.Fatalf("run %s at %q, want blocked at b", d.State, d.HaltStage)
	}
	for _, s := range d.Stages {
		if s.ID == "b" && !slices.Equal(s.Needs, []string{"owner decision"}) {
			t.Errorf("needs %v", s.Needs)
		}
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d = h.runToEnd(id)
	if d.State != store.RunSucceeded {
		t.Fatalf("after resume %s", d.State)
	}
	if h.ex.callCount("a") != 1 || h.ex.callCount("c") != 1 || h.ex.callCount("b") != 2 || h.ex.callCount("d") != 1 {
		t.Errorf("resume re-ran succeeded stages: %v", h.ex.calls)
	}
}

func TestResumeFromEarlierStageRerunsItsDependentsOnly(t *testing.T) {
	h := newHarness(t, map[string][]string{"d": {"fail", "ok"}})
	h.add(diamond, false)
	id := h.start("p")
	h.runToEnd(id)
	if _, err := h.eng.Resume(context.Background(), id, "b"); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("after resume %s", d.State)
	}
	want := map[string]int{"a": 1, "b": 2, "c": 1, "d": 2, "e": 1}
	for id, n := range want {
		if got := h.ex.callCount(id); got != n {
			t.Errorf("stage %s ran %d times, want %d", id, got, n)
		}
	}
}

func TestResumeRefusesRunningOrSucceededRun(t *testing.T) {
	h := newHarness(t, nil)
	h.add(diamond, false)
	id := h.start("p")
	if _, err := h.eng.Resume(context.Background(), id, "a"); err == nil {
		t.Error("resumed a running run")
	}
	h.runToEnd(id)
	if _, err := h.eng.Resume(context.Background(), id, "a"); err == nil {
		t.Error("resumed a succeeded run")
	}
}

func TestOneActiveRunPerPipeline(t *testing.T) {
	h := newHarness(t, nil)
	h.add(diamond, false)
	h.start("p")
	if _, err := h.eng.StartRun(context.Background(), "p", "manual"); !errors.Is(err, store.ErrActiveRun) {
		t.Fatalf("second run: %v, want ErrActiveRun", err)
	}
}

func TestCancelStopsRunningStagesAndPendingOnes(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang"}})
	h.ex.started = make(chan string, 10)
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n  - {id: b, cmd: x, needs: [a]}\n", false)
	id := h.start("p")
	done := make(chan RunDetail)
	go func() { done <- h.runToEnd(id) }()
	<-h.ex.started
	if err := h.eng.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	d := <-done
	if d.State != store.RunCancelled {
		t.Fatalf("run %s, want cancelled", d.State)
	}
	assertStates(t, d, map[string]string{"a": "cancelled", "b": "cancelled"})
}

func TestTimeoutFailsStage(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x, timeout: 50ms}\n", false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunFailed {
		t.Fatalf("run %s, want failed", d.State)
	}
}

func TestStoppingRunnerParksRunAsInterrupted(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang"}})
	h.ex.started = make(chan string, 10)
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 3}\n", false)
	id := h.start("p")
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error)
	go func() { errc <- h.eng.Loop(ctx, LoopOptions{}) }()
	<-h.ex.started
	cancel()
	<-errc
	d, _ := h.eng.Run(context.Background(), id)
	if d.State != store.RunFailed || !strings.Contains(d.HaltReason, "interrupted") {
		t.Fatalf("run %s (%s), want failed as interrupted", d.State, d.HaltReason)
	}
	if h.ex.callCount("a") != 1 {
		t.Errorf("interrupted stage was retried: %d calls", h.ex.callCount("a"))
	}
}

// Yield hands a run over between stages: the running stage finishes, nothing
// more starts, and the run is left running for the next executor. A runner
// stopped meanwhile parks its run as interrupted, as it does without Yield.
func TestYieldFinishesTheRunningStageAndStartsNoMore(t *testing.T) {
	setup := func(t *testing.T) (*harness, int64, context.CancelFunc, chan error) {
		h := newHarness(t, map[string][]string{"a": {"ok-later"}})
		h.ex.started, h.ex.release = make(chan string, 10), make(chan struct{})
		h.add("name: p\nstages:\n  - {id: a, cmd: x}\n  - {id: b, cmd: x, needs: [a]}\n", false)
		id := h.start("p")
		var yield atomic.Bool
		asked := make(chan struct{})
		opts := LoopOptions{Only: map[int64]bool{id: true}, UntilIdle: true, Yield: func() bool {
			if !yield.Load() {
				return false
			}
			select {
			case asked <- struct{}{}:
			default:
			}
			return true
		}}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		errc := make(chan error, 1)
		go func() { errc <- h.eng.Loop(ctx, opts) }()
		<-h.ex.started
		yield.Store(true)
		// Asked twice: Loop went round with the stage still running.
		for range 2 {
			select {
			case <-asked:
			case err := <-errc:
				t.Fatalf("Loop returned (%v) with a stage running", err)
			}
		}
		return h, id, cancel, errc
	}

	t.Run("handed over", func(t *testing.T) {
		h, id, _, errc := setup(t)
		close(h.ex.release)
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
		if d, _ := h.eng.Run(context.Background(), id); d.State != store.RunRunning || h.ex.callCount("b") != 0 {
			t.Fatalf("run %s, b started %d times; want it running with b not started", d.State, h.ex.callCount("b"))
		}
		if err := h.eng.Recover(context.Background()); err != nil {
			t.Fatal(err)
		}
		if d := h.runToEnd(id); d.State != store.RunSucceeded || h.ex.callCount("a") != 1 {
			t.Errorf("next executor: run %s, a ran %d times; want succeeded, once", d.State, h.ex.callCount("a"))
		}
	})
	t.Run("stopped meanwhile", func(t *testing.T) {
		h, id, cancel, errc := setup(t)
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatalf("Loop: %v", err)
		}
		if d, _ := h.eng.Run(context.Background(), id); d.State != store.RunFailed || !strings.Contains(d.HaltReason, "interrupted") {
			t.Errorf("run %s (%s), want failed as interrupted", d.State, d.HaltReason)
		}
	})
}

func TestRecoverParksCrashedAttemptAndCleansItsResource(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 3}\n  - {id: b, cmd: x, needs: [a]}\n", false)
	id := h.start("p")
	ctx := context.Background()
	// Simulate a process that started attempt 1 and crashed.
	stages, _ := h.eng.Store.ListStages(ctx, id)
	st := stages[0]
	st.Attempts = 1
	now := h.now
	st.StartedAt = &now
	if err := h.eng.Store.StartAttempt(ctx, st, store.Attempt{RunID: id, StageID: "a", Attempt: 1, LogPath: "x", StartedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Store.TrackResource(ctx, id, "a", 1, "fake:crashed", now); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(h.ex.cleaned, []string{"fake:crashed"}) {
		t.Errorf("cleaned %v, want [fake:crashed]", h.ex.cleaned)
	}
	d := h.runToEnd(id)
	if d.State != store.RunFailed || d.HaltStage != "a" || !strings.Contains(d.HaltReason, "interrupted") {
		t.Fatalf("run %s at %s (%s), want failed at a as interrupted", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("a") != 0 {
		t.Error("crashed attempt was retried automatically")
	}
}

// A crash with several runs of one pipeline running (#55) parks every one of
// them and cleans every tracked resource, not only the first run's.
func TestRecoverParksEveryRunningRunOfAPipeline(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nmax_running: 2\nstages:\n  - {id: a, cmd: x, retry: 3}\n", false)
	ids := []int64{h.start("p"), h.start("p")}
	ctx := context.Background()
	now := h.now
	for i, id := range ids {
		stages, _ := h.eng.Store.ListStages(ctx, id)
		st := stages[0]
		st.Attempts = 1
		st.StartedAt = &now
		if err := h.eng.Store.StartAttempt(ctx, st, store.Attempt{RunID: id, StageID: "a", Attempt: 1, LogPath: "x", StartedAt: now}); err != nil {
			t.Fatal(err)
		}
		if err := h.eng.Store.TrackResource(ctx, id, "a", 1, fmt.Sprintf("fake:crashed-%d", i), now); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.eng.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	cleaned := slices.Sorted(slices.Values(h.ex.cleaned))
	if !slices.Equal(cleaned, []string{"fake:crashed-0", "fake:crashed-1"}) {
		t.Errorf("cleaned %v, want both runs' resources", cleaned)
	}
	loopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := h.eng.Loop(loopCtx, LoopOptions{Only: map[int64]bool{ids[0]: true, ids[1]: true}, UntilIdle: true}); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		d, err := h.eng.Run(ctx, id)
		if err != nil || d.State != store.RunFailed || !strings.Contains(d.HaltReason, "interrupted") {
			t.Errorf("run %d %s (%s), %v; want failed as interrupted", id, d.State, d.HaltReason, err)
		}
	}
	if h.ex.callCount("a") != 0 {
		t.Error("a crashed attempt was retried automatically")
	}
}

func TestRunKeepsItsSpecSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	id := h.start("p")
	h.add("name: p\nstages:\n  - {id: z, cmd: x}\n", false)
	d := h.runToEnd(id)
	if d.State != store.RunSucceeded || len(d.Stages) != 1 || d.Stages[0].ID != "a" {
		t.Fatalf("run used the new spec: %+v", d.Stages)
	}
}

func TestScheduleFiresWhenDueAndNotWhileActive(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang"}})
	h.add("name: p\nschedule: {interval: 1h, jitter: 10m}\nstages:\n  - {id: a, cmd: x}\n", true)
	ctx := context.Background()
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	runs, _ := h.eng.Runs(ctx, "p", 10)
	if len(runs) != 1 {
		t.Fatalf("%d runs after first due tick, want 1", len(runs))
	}
	p, _ := h.eng.Store.GetPipeline(ctx, "p")
	if want := h.now.Add(time.Hour + 5*time.Minute); !p.NextDueAt.Equal(want) {
		t.Errorf("next due %v, want %v", p.NextDueAt, want)
	}
	// Due again, but the first run is still running: no new run, due time
	// unchanged so it fires as soon as the run settles.
	h.now = h.now.Add(2 * time.Hour)
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	runs, _ = h.eng.Runs(ctx, "p", 10)
	if len(runs) != 1 {
		t.Fatalf("%d runs while one is active, want 1", len(runs))
	}
	if err := h.eng.Store.FinishRun(ctx, runs[0].ID, store.RunFailed, "a", "x", nil, h.now); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	runs, _ = h.eng.Runs(ctx, "p", 10)
	if len(runs) != 2 {
		t.Fatalf("%d runs after the active one settled, want 2 (missed slots collapse into one)", len(runs))
	}
}

func TestDisabledPipelineNeverFires(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nschedule: {interval: 1h}\nstages:\n  - {id: a, cmd: x}\n", false)
	h.now = h.now.Add(48 * time.Hour)
	if err := h.eng.schedule(context.Background()); err != nil {
		t.Fatal(err)
	}
	if runs, _ := h.eng.Runs(context.Background(), "p", 10); len(runs) != 0 {
		t.Fatalf("disabled pipeline fired %d runs", len(runs))
	}
}

func TestAnchoredScheduleUsesSlots(t *testing.T) {
	sc := spec.Schedule{Interval: "168h", At: "2026-11-08T03:00:00+01:00"}
	noJitter := func(time.Duration) time.Duration { return 0 }
	at, _ := time.Parse(time.RFC3339, sc.At)
	cases := []struct {
		now  time.Time
		want time.Time
	}{
		{at.Add(-time.Hour), at},
		{at, at.Add(168 * time.Hour)},
		{at.Add(200 * time.Hour), at.Add(336 * time.Hour)},
	}
	for _, c := range cases {
		if got := NextDue(sc, c.now, noJitter); !got.Equal(c.want) {
			t.Errorf("NextDue(%v) = %v, want %v", c.now, got, c.want)
		}
	}
	// Enabling an anchored schedule waits for the next slot instead of firing.
	got := firstDue(&sc, at.Add(-time.Hour), noJitter)
	if !got.Equal(at) {
		t.Errorf("firstDue = %v, want %v", got, at)
	}
}

func TestShellStageEnvIsExact(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, "secrets.env")
	writeFile(t, envFile, "DB_URL=postgres://x\nUNLISTED=leak\n", 0o600)
	sp, err := spec.Load([]byte(fmt.Sprintf("name: p\nenv_file: %s\nenv: {LIMIT: '50', OTHER: nope}\nstages:\n  - {id: a, cmd: x, env_keys: [DB_URL, LIMIT]}\n", envFile)))
	if err != nil {
		t.Fatal(err)
	}
	e := &Engine{BaseEnv: []string{"PATH=/bin"}}
	env, err := e.stageEnv(store.Run{ID: 7, Pipeline: "p"}, nil, sp, sp.Stages[0], 1, "/w", "/r.json", nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		got[k] = v
	}
	for _, k := range []string{"UNLISTED", "OTHER"} {
		if _, ok := got[k]; ok {
			t.Errorf("%s leaked into the stage environment", k)
		}
	}
	if got["DB_URL"] != "postgres://x" || got["LIMIT"] != "50" || got["PATH"] != "/bin" || got["STAGEHAND_WORK"] != "/w" || got["STAGEHAND_RUN_ID"] != "7" {
		t.Errorf("env %v", got)
	}

	sp.Stages[0].EnvKeys = []string{"MISSING"}
	if _, err := e.stageEnv(store.Run{}, nil, sp, sp.Stages[0], 1, "/w", "/r", nil); err == nil {
		t.Error("missing env key did not fail")
	}
}

func TestEnvFileMustBePrivate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s.env")
	writeFile(t, path, "A=1\n", 0o644)
	if _, err := ReadEnvFile(path); err == nil {
		t.Error("world-readable env_file accepted")
	}
}

func pendingResources(t *testing.T, h *harness) []string {
	t.Helper()
	p, err := h.eng.Store.PendingCleanups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range p {
		out = append(out, c.Resource)
	}
	return out
}

func TestReleasedResourceIsNotCleanedAgain(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	h.runToEnd(h.start("p"))
	if got := pendingResources(t, h); len(got) != 0 {
		t.Fatalf("pending after a clean attempt: %v", got)
	}
	if err := h.eng.SweepCleanups(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(h.ex.cleaned) != 0 {
		t.Errorf("swept a released resource: %v", h.ex.cleaned)
	}
}

// An attempt that finished without confirming its resource is gone (for
// example a sandbox DELETE that returned 503) keeps a pending cleanup that is
// retried until it succeeds, even though the attempt itself succeeded.
func TestUnconfirmedCleanupIsRetriedUntilDone(t *testing.T) {
	h := newHarness(t, nil)
	h.ex.keepResource = true
	h.ex.cleanupFails = 1
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s", d.State)
	}
	// runToEnd's final sweep tried once and failed.
	if got := pendingResources(t, h); !slices.Equal(got, []string{"fake:a"}) {
		t.Fatalf("pending %v, want [fake:a] kept after a failed cleanup", got)
	}
	if err := h.eng.SweepCleanups(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := pendingResources(t, h); len(got) != 0 {
		t.Fatalf("pending %v after a successful retry", got)
	}
	if !slices.Equal(h.ex.cleaned, []string{"fake:a", "fake:a"}) {
		t.Errorf("cleanup calls %v, want two tries", h.ex.cleaned)
	}
}

func TestSweepLeavesRunningAttemptsAlone(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang"}})
	h.ex.started = make(chan string, 1)
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	id := h.start("p")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{id: true}})
	<-h.ex.started
	if err := h.eng.SweepCleanups(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.ex.mu.Lock()
	cleaned := slices.Clone(h.ex.cleaned)
	h.ex.mu.Unlock()
	if len(cleaned) != 0 {
		t.Errorf("sweep cleaned a running attempt's resource: %v", cleaned)
	}
}

// SIGTERM while an upstream stage has just succeeded: the shutdown fold must
// not start its dependent. The run stays running for the next runner.
func TestShutdownStartsNoNewStage(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n  - {id: b, cmd: x, needs: [a]}\n", false)
	id := h.start("p")
	ctx := context.Background()
	// Attempt of a finished but not folded yet, as at the moment SIGTERM lands.
	stages, _ := h.eng.Store.ListStages(ctx, id)
	st := stages[0]
	st.Attempts = 1
	now := h.now
	st.StartedAt = &now
	if err := h.eng.Store.StartAttempt(ctx, st, store.Attempt{RunID: id, StageID: "a", Attempt: 1, LogPath: "x", StartedAt: now}); err != nil {
		t.Fatal(err)
	}
	code := 0
	if err := h.eng.Store.FinishAttempt(ctx, store.Attempt{RunID: id, StageID: "a", Attempt: 1, State: store.AttemptSucceeded, ExitCode: &code, FinishedAt: &now}); err != nil {
		t.Fatal(err)
	}
	h.eng.stopAll(nil)
	if n := h.ex.callCount("b"); n != 0 {
		t.Fatalf("shutdown started b (%d calls)", n)
	}
	d, _ := h.eng.Run(ctx, id)
	if d.State != store.RunRunning {
		t.Fatalf("run %s; want it left running for the next runner", d.State)
	}
	assertStates(t, d, map[string]string{"a": "succeeded", "b": "pending"})
	// The next runner continues it.
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("next runner: %s", d.State)
	}
}

func TestStatusShowsResumedOlderRunAsActive(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail", "ok", "hang"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
	old := h.start("p")
	h.runToEnd(old) // fails
	newer := h.start("p")
	h.runToEnd(newer) // succeeds
	if _, err := h.eng.Resume(context.Background(), old, ""); err != nil {
		t.Fatal(err)
	}
	st, err := h.eng.Status(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	p := st.Pipelines[0]
	if p.ActiveRunID == nil || *p.ActiveRunID != old {
		t.Fatalf("active_run_id %v, want %d (the resumed run)", p.ActiveRunID, old)
	}
	if p.LastRun.ID != newer {
		t.Errorf("last_run %d, want %d", p.LastRun.ID, newer)
	}
}

func TestScheduleJSONUsesDocumentedKeys(t *testing.T) {
	raw, _ := json.Marshal(spec.Schedule{Interval: "1h", Jitter: "5m"})
	if string(raw) != `{"interval":"1h","jitter":"5m"}` {
		t.Errorf("schedule JSON %s", raw)
	}
}

// limitedExec allows one attempt at a time and fails any attempt that
// overlaps another, like a second run gateway on the one sandbox host port.
type limitedExec struct {
	mu      sync.Mutex
	active  int
	overlap bool
	ran     int
}

func (l *limitedExec) MaxConcurrent() int { return 1 }

func (l *limitedExec) Execute(ctx context.Context, job stage.Job) stage.Result {
	l.mu.Lock()
	l.active++
	clash := l.active > 1
	l.overlap = l.overlap || clash
	l.ran++
	l.mu.Unlock()
	defer func() { l.mu.Lock(); l.active--; l.mu.Unlock() }()
	if clash {
		return stage.Result{Outcome: stage.Failed, Summary: "address already in use"}
	}
	time.Sleep(50 * time.Millisecond)
	return stage.Result{Outcome: stage.Succeeded}
}

// Agent stages of different pipelines wait for the executor's slot instead
// of failing; the waiting run is neither started early nor settled.
func TestLimitedExecutorQueuesStagesAcrossRuns(t *testing.T) {
	h := newHarness(t, nil)
	lim := &limitedExec{}
	h.eng.Executors[spec.KindAgent] = lim
	agent := func(name string) string {
		return "name: " + name + "\nstages:\n  - {id: r, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m}\n"
	}
	h.add(agent("p1"), false)
	h.add(agent("p2"), false)
	r1, r2 := h.start("p1"), h.start("p2")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{r1: true, r2: true}, UntilIdle: true}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{r1, r2} {
		if d, _ := h.eng.Run(context.Background(), id); d.State != store.RunSucceeded {
			t.Errorf("run %d: %s (%s)", id, d.State, d.HaltReason)
		}
	}
	if lim.overlap || lim.ran != 2 {
		t.Errorf("overlap=%v ran=%d; want two sequential attempts", lim.overlap, lim.ran)
	}
}

// retryExec fails attempt 1 at once; later attempts run until cancelled.
type retryExec struct {
	slots     int
	retryRuns chan struct{} // closed when attempt 2 starts executing
	stopped   chan error    // attempt 2's context cause when it ends
}

func (r *retryExec) MaxConcurrent() int { return r.slots }

func (r *retryExec) Execute(ctx context.Context, job stage.Job) stage.Result {
	if job.Attempt == 1 {
		return stage.Result{Outcome: stage.Failed, Summary: "first try fails"}
	}
	close(r.retryRuns)
	select {
	case <-ctx.Done():
		r.stopped <- context.Cause(ctx)
		return stage.Result{Outcome: stage.Failed, Summary: "stopped"}
	case <-time.After(20 * time.Second):
		r.stopped <- nil
		return stage.Result{Outcome: stage.Succeeded}
	}
}

// With a spare slot (max_parallel > 1), a retry can start while the failed
// attempt's goroutine is still tearing down. That teardown must not remove
// the retry's in-flight entry, or cancelling the run never reaches the
// retry, which keeps its VM and model access until its own timeout.
func TestCancelReachesARetryStartedDuringTeardown(t *testing.T) {
	h := newHarness(t, nil)
	ex := &retryExec{slots: 2, retryRuns: make(chan struct{}), stopped: make(chan error, 1)}
	h.eng.Executors[spec.KindAgent] = ex
	// Hold attempt 1's teardown (after its result is recorded) until the
	// retry is executing: the interleaving the race needs.
	h.eng.afterFinishAttempt = func(_ int64, _ string, attempt int) {
		if attempt == 1 {
			select {
			case <-ex.retryRuns:
			case <-time.After(10 * time.Second):
			}
		}
	}
	// Attempt 1's teardown is complete once its slot is given back: both
	// attempts held one, so the agent count drops from 2 to 1.
	tornDown := func() bool {
		h.eng.mu.Lock()
		defer h.eng.mu.Unlock()
		return h.eng.running[spec.KindAgent] == 1
	}
	h.add("name: p\nstages:\n  - {id: r, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, retry: 1}\n", false)
	id := h.start("p")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	loopDone := make(chan error, 1)
	go func() { loopDone <- h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{id: true}, UntilIdle: true}) }()
	select {
	case <-ex.retryRuns:
	case <-time.After(10 * time.Second):
		t.Fatal("the retry never started")
	}
	for deadline := time.Now().Add(5 * time.Second); !tornDown(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("attempt 1's teardown did not finish")
		}
	}
	if err := h.eng.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-ex.stopped:
		if !errors.Is(cause, errCancelled) {
			t.Fatalf("retry ended with %v, want cancelled", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the run did not reach the retry")
	}
	if err := <-loopDone; err != nil {
		t.Fatal(err)
	}
	if d, _ := h.eng.Run(context.Background(), id); d.State != store.RunCancelled {
		t.Errorf("run %s, want cancelled", d.State)
	}
}

// #70: a succeeded stage may say downstream stages are not needed. They are
// recorded succeeded without running, and stages needing them still run.
func TestSkippedStagesDoNotRunAndTheirDependentsDo70(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"skip:b,c"}})
	h.add(diamond, false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
	for _, id := range []string{"b", "c"} {
		if n := h.ex.callCount(id); n != 0 {
			t.Errorf("skipped stage %s ran %d times", id, n)
		}
	}
	if h.ex.callCount("d") != 1 || h.ex.callCount("e") != 1 {
		t.Errorf("stages needing the skipped ones, or unrelated, did not run once: %v", h.ex.calls)
	}
	for _, s := range d.Stages {
		if (s.ID == "b" || s.ID == "c") && (s.State != store.StageSucceeded || len(s.Attempts) != 0 || s.Summary != "skipped: a said it is not needed") {
			t.Errorf("stage %s: %s, %d attempts, %q; want succeeded with no attempt and the skip summary", s.ID, s.State, len(s.Attempts), s.Summary)
		}
	}
}

// #70: a stage may skip only work downstream of itself; naming any other
// stage, or an empty name, fails the attempt, and nothing it named is skipped.
func TestSkippingAStageOutsideTheDownstreamFails70(t *testing.T) {
	for _, skip := range []string{"skip:e", "skip:b,nope", "skip:a", "skip:,b", "skip:b,,c"} {
		h := newHarness(t, map[string][]string{"a": {skip}})
		h.add(diamond, false)
		d := h.runToEnd(h.start("p"))
		if d.State != store.RunFailed || d.HaltStage != "a" {
			t.Fatalf("%s: run %s at %q, want failed at a", skip, d.State, d.HaltStage)
		}
		if !strings.Contains(d.HaltReason, "is not a stage that needs a") {
			t.Errorf("%s: halt reason %q", skip, d.HaltReason)
		}
		for _, s := range d.Stages {
			if s.ID == "b" && s.State == store.StageSucceeded {
				t.Errorf("%s: b was skipped although the skip list was refused", skip)
			}
			if s.ID == "a" && (len(s.Attempts) != 1 || s.Attempts[0].State != store.AttemptFailed) {
				t.Errorf("%s: a's attempts %+v, want one failed attempt", skip, s.Attempts)
			}
		}
	}
}

// #70: a refused skip list is a failed attempt, so the stage's retry budget
// applies and the retry's own decision stands.
func TestRefusedSkipListIsRetried70(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"skip:nope", "skip:b"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 1}\n  - {id: b, cmd: x, needs: [a]}\n  - {id: c, cmd: x, needs: [b]}\n", false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded after the retry", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("a") != 2 || h.ex.callCount("b") != 0 || h.ex.callCount("c") != 1 {
		t.Errorf("calls %v, want a twice, b skipped, c once", h.ex.calls)
	}
}

const optionalChain70 = `
name: p
stages:
  - {id: sel, cmd: x}
  - {id: ver, cmd: x, needs: [sel]}
  - {id: opt, cmd: x, needs: [ver]}
  - {id: pub, cmd: x, needs: [opt]}
`

// #70: skipping a stage waives its run, not its needs. While ver has not
// succeeded, nothing after it runs; on resume the retained selector's
// decision still holds unless --from names the skipped stage or reruns the
// selector.
func TestSkipWaitsForTheSkippedStagesNeedsAndSurvivesResume70(t *testing.T) {
	for _, tc := range []struct {
		from    string
		sel     []string
		optRuns int
	}{
		{"", []string{"skip:opt"}, 0},
		{"ver", []string{"skip:opt"}, 0},
		{"opt", []string{"skip:opt"}, 1},
		{"sel", []string{"skip:opt", "ok"}, 1},
	} {
		h := newHarness(t, map[string][]string{"sel": tc.sel, "ver": {"fail", "ok"}})
		h.add(optionalChain70, false)
		id := h.start("p")
		d := h.runToEnd(id)
		if d.State != store.RunFailed || d.HaltStage != "ver" {
			t.Fatalf("from %q: run %s at %q, want failed at ver", tc.from, d.State, d.HaltStage)
		}
		if got := states(d); got["opt"] == store.StageSucceeded || got["pub"] == store.StageSucceeded || h.ex.callCount("pub") != 0 {
			t.Fatalf("from %q: past a failed prerequisite: %v, calls %v", tc.from, got, h.ex.calls)
		}
		if _, err := h.eng.Resume(context.Background(), id, tc.from); err != nil {
			t.Fatal(err)
		}
		d = h.runToEnd(id)
		if d.State != store.RunSucceeded {
			t.Fatalf("from %q: resumed run %s at %q (%s)", tc.from, d.State, d.HaltStage, d.HaltReason)
		}
		if n := h.ex.callCount("opt"); n != tc.optRuns {
			t.Errorf("from %q: opt ran %d times, want %d (calls %v)", tc.from, n, tc.optRuns, h.ex.calls)
		}
		if h.ex.callCount("pub") != 1 {
			t.Errorf("from %q: pub ran %d times, want 1", tc.from, h.ex.callCount("pub"))
		}
	}
}

// #70: a stage skipped after a resume makes no decision: a skip list from
// the attempt it ran before the resume no longer applies.
func TestASkippedStagesOldSkipListIsIgnored70(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"ok", "skip:opt"}, "opt": {"skip:pub"}, "ver": {"fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: sel, cmd: x}\n  - {id: opt, cmd: x, needs: [sel]}\n  - {id: ver, cmd: x, needs: [opt]}\n  - {id: pub, cmd: x, needs: [ver]}\n", false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "ver" {
		t.Fatalf("run %s at %q, want failed at ver", d.State, d.HaltStage)
	}
	if _, err := h.eng.Resume(context.Background(), id, "sel"); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("resumed run %s at %q (%s)", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("opt") != 1 || h.ex.callCount("pub") != 1 {
		t.Errorf("calls %v: want opt once (before the resume) and pub once", h.ex.calls)
	}
}

// #70: --from a skipped stage keeps its override until it succeeds. When it
// fails beside another stage that becomes the halt stage, a plain resume
// still runs it rather than reviving the old skip.
func TestForcedStageStaysForcedAcrossAPlainResume70(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"skip:opt"}, "opt": {"fail", "ok"}, "gate": {"fail", "fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: sel, cmd: x}\n  - {id: gate, cmd: x}\n  - {id: opt, cmd: x, needs: [sel]}\n  - {id: pub, cmd: x, needs: [opt, gate]}\n", false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "gate" || h.ex.callCount("opt") != 0 {
		t.Fatalf("run %s at %q, opt ran %d times; want failed at gate with opt skipped", d.State, d.HaltStage, h.ex.callCount("opt"))
	}
	for _, from := range []string{"opt", ""} {
		if _, err := h.eng.Resume(context.Background(), id, from); err != nil {
			t.Fatal(err)
		}
		d := h.runToEnd(id)
		if from == "opt" && (d.State != store.RunFailed || d.HaltStage != "gate") {
			t.Fatalf("after --from opt: run %s at %q, want failed at gate", d.State, d.HaltStage)
		}
		if from == "" && d.State != store.RunSucceeded {
			t.Fatalf("after a plain resume: run %s at %q (%s)", d.State, d.HaltStage, d.HaltReason)
		}
	}
	if h.ex.callCount("opt") != 2 || h.ex.callCount("pub") != 1 {
		t.Errorf("calls %v: want opt twice (failed, then ok) and pub once", h.ex.calls)
	}
}

// #70: an explicit --from upstream of a forced stage asks again whether it is
// needed, so the selector's new decision applies.
func TestRewindingTheSelectorClearsTheOverride70(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"skip:opt", "skip:opt"}, "opt": {"fail"}, "gate": {"fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: sel, cmd: x}\n  - {id: opt, cmd: x, needs: [sel]}\n  - {id: gate, cmd: x}\n", false)
	id := h.start("p")
	h.runToEnd(id)
	if _, err := h.eng.Resume(context.Background(), id, "opt"); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunFailed || h.ex.callCount("opt") != 1 {
		t.Fatalf("after --from opt: run %s, opt ran %d times; want failed with opt run once", d.State, h.ex.callCount("opt"))
	}
	if _, err := h.eng.Resume(context.Background(), id, "sel"); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("after --from sel: run %s at %q (%s)", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("sel") != 2 || h.ex.callCount("opt") != 1 {
		t.Errorf("calls %v: want sel asked again and opt skipped again", h.ex.calls)
	}
}

// #72: one scheduler pass skips a chain of waived stages whatever order the
// spec declares them in: each waived stage is visited after the stages it
// needs.
func TestAWaivedChainDeclaredInReverseIsSkipped72(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"skip:o1,o2,o3"}})
	h.add("name: p\nstages:\n  - {id: pub, cmd: x, needs: [o3]}\n  - {id: o3, cmd: x, needs: [o2]}\n  - {id: o2, cmd: x, needs: [o1]}\n  - {id: o1, cmd: x, needs: [sel]}\n  - {id: sel, cmd: x}\n", false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
	if !slices.Equal(h.ex.calls, []string{"sel", "pub"}) {
		t.Errorf("calls %v, want sel then pub with o1-o3 skipped", h.ex.calls)
	}
}

// #72, #76: a stored skip list that does not pass when it is replayed (not
// a list, a null or empty name, a name outside the stage's reach) fails the
// stage that wrote it, with the reason, instead of being read as no skip list
// and running the stages it skipped.
func TestAStoredSkipListThatDoesNotDecodeFailsItsStage72(t *testing.T) {
	for _, stored := range []string{`{`, `null`, `[]`, `"opt"`, `["opt",null]`, `[null]`, `[""]`, `["opt","nope"]`, `["sel"]`} {
		h := newHarness(t, map[string][]string{"sel": {"skip:opt"}, "ver": {"fail", "ok"}})
		h.add(optionalChain70, false)
		id := h.start("p")
		if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "ver" {
			t.Fatalf("%s: run %s at %q, want failed at ver", stored, d.State, d.HaltStage)
		}
		corruptSkip(t, h, id, "sel", stored)
		if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
			t.Fatal(err)
		}
		d := h.runToEnd(id)
		if d.State != store.RunFailed || d.HaltStage != "sel" || !strings.Contains(d.HaltReason, "stored skip list") {
			t.Fatalf("%s: run %s at %q (%s), want failed at sel naming the stored skip list", stored, d.State, d.HaltStage, d.HaltReason)
		}
		if h.ex.callCount("ver") != 1 || h.ex.callCount("opt") != 0 || h.ex.callCount("pub") != 0 {
			t.Errorf("%s: calls %v, want nothing run after the unreadable list", stored, h.ex.calls)
		}
	}
}

// corruptSkip overwrites the skip list a run's stage stored, as a damaged
// database would.
func corruptSkip(t *testing.T, h *harness, id int64, stageID, stored string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(h.eng.Home, "stagehand.db")+"?_pragma=busy_timeout(15000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE stage_attempts SET skip_json=? WHERE run_id=? AND stage_id=?`, stored, id, stageID); err != nil {
		t.Fatal(err)
	}
}

// #75: when replay refuses a retained stage's skip list, that stage fails
// and nothing after it starts, even a stage whose direct needs were
// retained as succeeded by the resume.
func TestNothingAfterARefusedSkipListStarts75(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"skip:pub"}, "opt": {"fail", "ok"}})
	h.add(optionalChain70, false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "opt" {
		t.Fatalf("run %s at %q, want failed at opt", d.State, d.HaltStage)
	}
	corruptSkip(t, h, id, "sel", `{`)
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d := h.runToEnd(id)
	if d.State != store.RunFailed || d.HaltStage != "sel" {
		t.Fatalf("run %s at %q (%s), want failed at sel", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("opt") != 1 || h.ex.callCount("pub") != 0 {
		t.Errorf("calls %v: opt or pub ran after sel's skip list was refused", h.ex.calls)
	}
}

// #77: a stored skip list that names a real stage outside the writer's reach
// is refused as a whole on replay: that stage is not skipped but runs, and
// the writer fails.
func TestAStoredSkipListCannotSkipAnUnrelatedStage77(t *testing.T) {
	h := newHarness(t, map[string][]string{"sel": {"skip:opt"}, "side": {"fail", "ok"}})
	h.add(optionalChain70+"  - {id: side, cmd: x}\n", false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "side" {
		t.Fatalf("run %s at %q, want failed at side", d.State, d.HaltStage)
	}
	corruptSkip(t, h, id, "sel", `["side"]`)
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d := h.runToEnd(id)
	if h.ex.callCount("side") != 2 {
		t.Errorf("side ran %d times, want 2: the corrupted list skipped it (calls %v)", h.ex.callCount("side"), h.ex.calls)
	}
	if d.State != store.RunFailed || d.HaltStage != "sel" || !strings.Contains(d.HaltReason, "refused") {
		t.Errorf("run %s at %q (%s), want failed at sel with the list refused", d.State, d.HaltStage, d.HaltReason)
	}
}

// While a holder finishes its stages for a waiting serve, that serve cannot
// sweep yet, so the holder still does (#110). A backend that does not answer
// the sweep must delay neither the hand-over nor a cancel.
func TestYieldingHolderStillSweeps110(t *testing.T) {
	for name, tc := range map[string]struct{ hangs, cancel bool }{
		"backend answers":                  {},
		"backend is silent":                {hangs: true},
		"backend is silent, run cancelled": {hangs: true, cancel: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, map[string][]string{"a": {"ok"}, "b": {"ok-later"}})
			h.ex.keepResource, h.ex.cleanupFails = true, 1
			h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", false)
			h.runToEnd(h.start("p"))
			if got := pendingResources(t, h); !slices.Equal(got, []string{"fake:a"}) {
				t.Fatalf("pending %v, want [fake:a]", got)
			}
			h.ex.keepResource, h.ex.cleanupHangs = false, tc.hangs
			var log bytes.Buffer
			h.eng.Log = slog.New(slog.NewTextHandler(&log, nil))
			h.ex.started, h.ex.release = make(chan string, 1), make(chan struct{})
			h.add("name: q\nstages:\n  - {id: b, cmd: x}\n", false)
			id := h.start("q")
			var yield, late atomic.Bool
			var asked atomic.Int32
			start := h.now
			h.eng.Now = func() time.Time {
				if late.Load() {
					return start.Add(CleanupInterval)
				}
				return start
			}
			swept := func() int {
				h.ex.mu.Lock()
				defer h.ex.mu.Unlock()
				return len(h.ex.cleaned)
			}
			errc := make(chan error, 1)
			go func() {
				errc <- h.eng.Loop(context.Background(), LoopOptions{Only: map[int64]bool{id: true}, UntilIdle: true, Yield: func() bool {
					if yield.Load() {
						asked.Add(1)
						return true
					}
					return false
				}})
			}()
			wait := func(what string, ok func() bool) {
				t.Helper()
				for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("no %s", what)
					}
				}
			}
			<-h.ex.started
			yield.Store(true)
			// The sweep is due only once Loop is past its ordinary pass.
			wait("second question to Yield", func() bool { return asked.Load() >= 2 })
			before := swept()
			late.Store(true)
			wait("sweep while the holder yields", func() bool { return swept() > before })
			if !tc.hangs {
				wait("confirmed cleanup", func() bool { return !slices.Contains(pendingResources(t, h), "fake:a") })
			}
			if tc.cancel {
				if err := h.eng.Cancel(context.Background(), id); err != nil {
					t.Fatal(err)
				}
			} else {
				close(h.ex.release)
			}
			select {
			case err := <-errc:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the holder waits for its sweep")
			}
			if strings.Contains(log.String(), "level=ERROR") {
				t.Errorf("ending the sweep is logged as an error:\n%s", log.String())
			}
		})
	}
}

// A due time that has passed wakes Loop once. Kept, it would make Loop spin
// (#106).
func TestAPassedDueTimeWakesLoopOnce106(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.noteDue(h.now.Add(-time.Second))
	if first, next := h.eng.sleepFor(time.Minute), h.eng.sleepFor(time.Minute); first != 0 || next != time.Minute {
		t.Errorf("sleeps %s, then %s; want 0s, then 1m0s", first, next)
	}
}
