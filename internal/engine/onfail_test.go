package engine

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/gitmoot/stagehand/internal/store"
)

// shards is the explainer-video shape (#82): parallel shards whose failure
// should not stop the build that falls back without them.
const shards = `
name: p
stages:
  - {id: prep, cmd: x}
  - {id: s1, cmd: x, needs: [prep], on_fail: continue, retry: 1}
  - {id: s2, cmd: x, needs: [prep], on_fail: continue}
  - {id: build, cmd: x, needs: [s1, s2]}
  - {id: after, cmd: x, needs: [build]}
`

func TestOnFailContinueRunsTheStagesAfterAFailure82(t *testing.T) {
	h := newHarness(t, map[string][]string{"s1": {"fail"}})
	h.add(shards, false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded || d.HaltStage != "" {
		t.Fatalf("run %s halted at %q, want succeeded", d.State, d.HaltStage)
	}
	assertStates(t, d, map[string]string{"prep": "succeeded", "s1": "failed", "s2": "succeeded", "build": "succeeded", "after": "succeeded"})
	if !slices.Equal(d.FailedStages, []string{"s1"}) {
		t.Errorf("failed_stages %v, want [s1]", d.FailedStages)
	}
	if n := h.ex.callCount("s1"); n != 2 {
		t.Errorf("s1 ran %d times, want 2 (its retry first)", n)
	}
	if i := slices.Index(h.ex.calls, "build"); slices.Contains(h.ex.calls[i:], "s1") {
		t.Errorf("build started before s1's retry: %v", h.ex.calls)
	}
}

func TestOnFailContinueToleratesEveryShardFailing82(t *testing.T) {
	h := newHarness(t, map[string][]string{"s1": {"fail"}, "s2": {"fail"}})
	h.add(shards, false)
	d := h.runToEnd(h.start("p"))
	if d.State != store.RunSucceeded || !slices.Equal(d.FailedStages, []string{"s1", "s2"}) {
		t.Fatalf("run %s with failed_stages %v, want succeeded with [s1 s2]", d.State, d.FailedStages)
	}
	if h.ex.callCount("after") != 1 {
		t.Errorf("after did not run: %v", h.ex.calls)
	}
}

// A later failure parks the run at that stage, and a plain resume keeps the
// stage the run continued past: the stages after it already ran without it.
func TestOnFailContinueNeverHaltsTheRunOrRerunsOnResume82(t *testing.T) {
	h := newHarness(t, map[string][]string{"s1": {"fail"}, "after": {"fail", "ok"}})
	h.add(shards, false)
	id := h.start("p")
	d := h.runToEnd(id)
	if d.State != store.RunFailed || d.HaltStage != "after" {
		t.Fatalf("run %s halted at %q, want failed at after", d.State, d.HaltStage)
	}
	if d.FailedStages != nil {
		t.Errorf("a failed run lists failed_stages %v", d.FailedStages)
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d = h.runToEnd(id)
	if d.State != store.RunSucceeded || !slices.Equal(d.FailedStages, []string{"s1"}) {
		t.Fatalf("after resume: %s with failed_stages %v, want succeeded with [s1]", d.State, d.FailedStages)
	}
	want := map[string]int{"prep": 1, "s1": 2, "s2": 1, "build": 1, "after": 2}
	for id, n := range want {
		if got := h.ex.callCount(id); got != n {
			t.Errorf("stage %s ran %d times, want %d", id, got, n)
		}
	}
}

func TestOnFailContinueResumeFromTheStageRerunsIt82(t *testing.T) {
	h := newHarness(t, map[string][]string{"s1": {"fail", "fail", "ok"}, "after": {"fail", "ok"}})
	h.add(shards, false)
	id := h.start("p")
	h.runToEnd(id)
	if _, err := h.eng.Resume(context.Background(), id, "s1"); err != nil {
		t.Fatal(err)
	}
	d := h.runToEnd(id)
	if d.State != store.RunSucceeded || d.FailedStages != nil {
		t.Fatalf("after resume --from s1: %s with failed_stages %v, want succeeded with none", d.State, d.FailedStages)
	}
	want := map[string]int{"prep": 1, "s1": 3, "s2": 1, "build": 2, "after": 2}
	for id, n := range want {
		if got := h.ex.callCount(id); got != n {
			t.Errorf("stage %s ran %d times, want %d", id, got, n)
		}
	}
}

// A stage whose attempt a runner stop interrupted did not fail on its own:
// the run parks at it as without on_fail, the stages after it never start,
// and a resume reruns it (#84).
func TestOnFailContinueDoesNotCoverARunnerStop84(t *testing.T) {
	h := newHarness(t, map[string][]string{"s1": {"hang", "ok"}})
	h.ex.started = make(chan string, 10)
	h.add(shards, false)
	id := h.start("p")
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error)
	go func() { errc <- h.eng.Loop(ctx, LoopOptions{}) }()
	for s := range h.ex.started {
		if s == "s1" {
			break
		}
	}
	cancel()
	<-errc
	// The next runner continues the run.
	d := h.runToEnd(id)
	if d.State != store.RunFailed || d.HaltStage != "s1" || !strings.Contains(d.HaltReason, "interrupted") {
		t.Fatalf("run %s at %q (%s), want failed at s1 as interrupted", d.State, d.HaltStage, d.HaltReason)
	}
	if h.ex.callCount("build") != 0 || h.ex.callCount("after") != 0 {
		t.Fatalf("stages after an interrupted s1 ran: %v", h.ex.calls)
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	d = h.runToEnd(id)
	if d.State != store.RunSucceeded || d.FailedStages != nil || h.ex.callCount("s1") != 2 {
		t.Fatalf("after resume: %s, failed_stages %v, s1 ran %d times; want succeeded, none, 2", d.State, d.FailedStages, h.ex.callCount("s1"))
	}
}

// The same for an attempt a crash left running, which Recover marks
// interrupted.
func TestOnFailContinueDoesNotCoverACrash84(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: p\nstages:\n  - {id: a, cmd: x, on_fail: continue, retry: 3}\n  - {id: b, cmd: x, needs: [a]}\n", false)
	id := h.start("p")
	ctx := context.Background()
	stages, _ := h.eng.Store.ListStages(ctx, id)
	st := stages[0]
	st.Attempts = 1
	now := h.now
	st.StartedAt = &now
	if err := h.eng.Store.StartAttempt(ctx, st, store.Attempt{RunID: id, StageID: "a", Attempt: 1, LogPath: "x", StartedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	d := h.runToEnd(id)
	if d.State != store.RunFailed || d.HaltStage != "a" || h.ex.callCount("b") != 0 {
		t.Fatalf("run %s at %q, b ran %d times; want failed at a and b not run", d.State, d.HaltStage, h.ex.callCount("b"))
	}
}

// on_fail covers failures only: a blocked result or a usage limit stops the
// stages after it as before, and a tolerated failure beside a usage limit
// does not turn the skipped run into a failed one.
func TestOnFailContinueDoesNotCoverBlockedOrLimited82(t *testing.T) {
	for _, tc := range []struct{ name, s1, s2, run, s1State, s2State string }{
		{"blocked", "blocked", "ok", store.RunBlocked, store.StageBlocked, store.StageSucceeded},
		{"limited", "limit-long", "ok", store.RunSkipped, store.StageSkipped, store.StageSucceeded},
		{"limited beside a tolerated failure", "limit-long", "fail", store.RunSkipped, store.StageSkipped, store.StageFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, map[string][]string{"s1": {tc.s1}, "s2": {tc.s2}})
			h.add(shards, false)
			d := h.runToEnd(h.start("p"))
			if d.State != tc.run {
				t.Fatalf("run %s, want %s", d.State, tc.run)
			}
			assertStates(t, d, map[string]string{"s1": tc.s1State, "s2": tc.s2State, "build": "skipped", "after": "skipped"})
			if h.ex.callCount("build") != 0 {
				t.Error("build ran")
			}
		})
	}
}
