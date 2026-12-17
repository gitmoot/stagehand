package engine

import (
	"context"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/store"
)

// untilDeferred executes run id until stageID waits for a deferred retry
// that is still ahead, then moves the clock past the wait.
func (h *harness) untilDeferred(id int64, stageID string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waiting := func(ctx context.Context) bool {
		stages, err := h.eng.Store.ListStages(ctx, id)
		if err != nil {
			return false
		}
		for _, st := range stages {
			if st.StageID == stageID && st.State == store.StagePending && st.LimitedUntil != nil && st.LimitedUntil.After(h.now) {
				return true
			}
		}
		return false
	}
	if err := h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{id: true}, Done: waiting}); err != nil {
		h.t.Fatalf("stage %s never waited for a deferred retry: %v", stageID, err)
	}
	h.eng.wg.Wait()
	h.now = h.now.Add(31 * time.Second)
}

// An attempt the backend did not start (sandboxd draining) leaves the stage
// pending until the requested time, and neither it nor the wait uses the
// stage's retry budget: with retry 1, a deferral then a real failure still
// leaves the one retry, which succeeds.
func TestDeferredAttemptWaitsAndKeepsTheRetryBudget(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"r": {"defer", "defer", "fail", "ok"}})
	h.add("name: p\nstages:\n"+agentStage("r", ", retry: 1")+"  - {id: d, cmd: x, needs: [r]}\n", false)
	id := h.start("p")
	h.untilDeferred(id, "r")
	h.untilDeferred(id, "r")
	d := h.runToEnd(id)
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
	r := stageOf(t, d, "r")
	got := []string{}
	for _, a := range r.Attempts {
		got = append(got, a.State)
	}
	if want := []string{"deferred", "deferred", "failed", "succeeded"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Errorf("attempts %v, want %v", got, want)
	}
	if h.ex.callCount("d") != 1 {
		t.Errorf("d ran %d times, want 1", h.ex.callCount("d"))
	}
}

// A deferred stage does not run again before the backend's requested time.
func TestDeferredAttemptIsNotRetriedEarly(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"r": {"defer", "ok"}})
	h.add("name: p\nstages:\n"+agentStage("r", ""), false)
	id := h.start("p")
	h.untilDeferred(id, "r")
	h.now = h.now.Add(-2 * time.Second) // 29s after the deferral
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = h.eng.Loop(ctx, LoopOptions{Only: map[int64]bool{id: true}})
	h.eng.wg.Wait()
	if n := h.ex.callCount("r"); n != 1 {
		t.Fatalf("r ran %d times before its wait ended, want 1", n)
	}
	h.now = h.now.Add(2 * time.Second)
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("run %s, want succeeded", d.State)
	}
}

// A backend that keeps refusing fails the stage after DeferLimit. That is a
// runner fault, so it parks the run even under on_fail: continue, and a
// resume gives the stage a fresh limit.
func TestEndlessDeferralFailsTheStageAndParksTheRun(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"r": {"defer", "defer", "defer", "defer", "ok"}})
	h.eng.DeferLimit = time.Minute
	h.add("name: p\nstages:\n"+agentStage("r", ", on_fail: continue")+"  - {id: d, cmd: x, needs: [r]}\n", false)
	id := h.start("p")
	h.untilDeferred(id, "r") // attempt 1 at 0s
	h.untilDeferred(id, "r") // attempt 2 at 31s
	d := h.runToEnd(id)      // attempt 3 at 62s: deferred for over a minute
	if d.State != store.RunFailed || d.HaltStage != "r" || d.FailedStages != nil {
		t.Fatalf("run %s at %q, failed_stages %v; want failed at r", d.State, d.HaltStage, d.FailedStages)
	}
	if h.ex.callCount("d") != 0 {
		t.Error("d ran after r gave up")
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	h.untilDeferred(id, "r") // attempt 4: a fresh limit, not an instant failure
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("after resume: run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
}

// Only time spent trying counts toward DeferLimit (#91): a retry long after
// its requested time (the runner was down for hours) starts a new streak
// instead of failing the stage on its first refusal back.
func TestDeferralStreakRestartsAfterTheRunnerWasDown91(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"r": {"defer", "defer", "ok"}})
	h.eng.DeferLimit = time.Minute
	h.add("name: p\nstages:\n"+agentStage("r", ""), false)
	id := h.start("p")
	h.untilDeferred(id, "r")         // attempt 1 at 0s, retry at 30s
	h.now = h.now.Add(2 * time.Hour) // the runner was down
	h.untilDeferred(id, "r")         // attempt 2: a new streak, not over the limit
	if d := h.runToEnd(id); d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
}

// The loop wakes when a waiting stage is due, not at its next poll (#94).
// Otherwise a poll longer than deferGap starts every retry late enough to
// break the deferral streak, and a stage sandboxd keeps refusing would
// retry forever instead of reaching DeferLimit.
func TestDeferredRetryWakesTheLoopWhenDue94(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"r": {"defer-soon", "defer-soon", "ok"}})
	h.eng.Now = time.Now
	h.eng.Poll = time.Hour
	h.add("name: p\nstages:\n"+agentStage("r", ""), false)
	id := h.start("p")
	start := time.Now()
	d := h.runToEnd(id)
	if d.State != store.RunSucceeded {
		t.Fatalf("run %s at %q (%s), want succeeded", d.State, d.HaltStage, d.HaltReason)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("two 50ms deferrals took %s with a 1h poll", took)
	}
}
