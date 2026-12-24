package engine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/stage"
	"github.com/gitmoot/stagehand/internal/store"
)

// With max_attempts 1 nothing gives a stage a second attempt: not retry, not a
// usage limit, not resume. The run ends failed (never skipped, even for a
// limit), and a refused resume leaves it as it was.
func TestMaxAttemptsOneIsOneAttempt137(t *testing.T) {
	for _, step := range []string{"fail", "limit-short", "limit-long", "blocked"} {
		for _, event := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s event=%v", step, event), func(t *testing.T) {
				ctx := context.Background()
				h := newLimitHarness(t, map[string][]string{"r": {step, "ok"}})
				h.add("name: ev\nevents: {max_queued: 3}\nstages:\n"+agentStage("r", ", retry: 3, max_attempts: 1")+
					"  - {id: d, cmd: x, needs: [r]}\n", true)
				var id int64
				if event {
					if _, err := h.trigger("k", "body"); err != nil {
						t.Fatal(err)
					}
					h.drain()
					runs, err := h.eng.Runs(ctx, "ev", 10)
					if err != nil || len(runs) != 1 {
						t.Fatalf("runs %v, %v", runs, err)
					}
					id = runs[0].ID
				} else {
					id = h.start("ev")
				}
				d := h.runToEnd(id)
				want := store.RunFailed
				if step == "blocked" {
					want = store.RunBlocked
				}
				if d.State != want || d.HaltStage != "r" || d.LimitedUntil != nil {
					t.Fatalf("run %s at %q (%s), limited until %v; want %s at r", d.State, d.HaltStage, d.HaltReason, d.LimitedUntil, want)
				}
				if strings.HasPrefix(step, "limit") && !(strings.Contains(d.HaltReason, "usage limit") && strings.Contains(d.HaltReason, "max_attempts 1 reached")) {
					t.Errorf("halt reason %q names neither the limit nor the cap", d.HaltReason)
				}
				h.now = h.now.Add(6 * time.Hour)
				for _, from := range []string{"", "r", "d"} {
					if _, err := h.eng.Resume(ctx, id, from); err == nil || !strings.Contains(err.Error(), `stage "r" would run again, and its max_attempts 1 is reached`) {
						t.Errorf("resume from %q: %v; want it refused", from, err)
					}
				}
				if after := h.runToEnd(id); !reflect.DeepEqual(after, d) {
					t.Errorf("a refused resume changed the run:\n%+v\nwas\n%+v", after, d)
				}
				if n := h.ex.callCount("r"); n != 1 {
					t.Errorf("r ran %d times, want 1", n)
				}
			})
		}
	}
}

// An attempt a crash cut off counts: the model may have been called.
func TestMaxAttemptsCountsACrashedAttempt137(t *testing.T) {
	ctx := context.Background()
	h := newLimitHarness(t, nil)
	h.add("name: p\nstages:\n"+agentStage("r", ", max_attempts: 1"), false)
	id := h.start("p")
	stages, err := h.eng.Store.ListStages(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	st := stages[0]
	st.Attempts, st.StartedAt = 1, &h.now
	if err := h.eng.Store.StartAttempt(ctx, st, store.Attempt{RunID: id, StageID: "r", Attempt: 1, LogPath: "x", StartedAt: h.now}); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunFailed || !strings.Contains(d.HaltReason, "interrupted") {
		t.Fatalf("run %s (%s), want failed as interrupted", d.State, d.HaltReason)
	}
	if _, err := h.eng.Resume(ctx, id, ""); err == nil {
		t.Error("the run was resumed; the crashed attempt was its only one")
	}
	if n := h.ex.callCount("r"); n != 0 {
		t.Errorf("r ran %d more times", n)
	}
}

// The cap counts and holds for the capped stage only: the attempts of a stage
// before it take none away, and a stage after it that failed can be resumed,
// on the answer the capped stage gave.
func TestMaxAttemptsIsPerStage137(t *testing.T) {
	h := newLimitHarness(t, map[string][]string{"a": {"fail", "ok"}, "r": {"fail", "ok"}, "d": {"fail", "ok"}})
	h.add("name: p\nstages:\n  - {id: a, cmd: x, retry: 1}\n"+agentStage("r", ", needs: [a], retry: 1, max_attempts: 2")+
		"  - {id: d, cmd: x, needs: [r]}\n", false)
	id := h.start("p")
	if d := h.runToEnd(id); d.State != store.RunFailed || d.HaltStage != "d" {
		t.Fatalf("run %s at %q (%s), want failed at d", d.State, d.HaltStage, d.HaltReason)
	}
	if _, err := h.eng.Resume(context.Background(), id, ""); err != nil {
		t.Fatal(err)
	}
	if d := h.runToEnd(id); d.State != store.RunSucceeded || h.ex.callCount("r") != 2 || h.ex.callCount("d") != 2 {
		t.Fatalf("run %s, r ran %d times, d %d; want succeeded, 2, 2", d.State, h.ex.callCount("r"), h.ex.callCount("d"))
	}
}

// Whatever the outcomes, retries, waits and resumes, a stage capped at n
// attempts is started exactly as often as without the cap, but at most n
// times. Attempts the backend refused to start do not count.
func TestMaxAttemptsBoundsEverySequence137(t *testing.T) {
	const seed = 137
	rnd := rand.New(rand.NewPCG(seed, seed))
	outcomes := []string{"ok", "fail", "fail", "limit-short", "limit-short", "limit-long", "defer", "blocked"}
	capped, reached := 0, map[string]int{}
	h := newLimitHarness(t, nil)
	for i := range 300 {
		script := make([]string, 12)
		for j := range script {
			script[j] = outcomes[rnd.IntN(len(outcomes))]
		}
		retry, limit, resumes := rnd.IntN(4), 1+rnd.IntN(4), rnd.IntN(4)
		free := h.startsOf(t, retry, 0, resumes, script)
		got := h.startsOf(t, retry, limit, resumes, script)
		if want := min(free, limit); got != want {
			t.Fatalf("seed %d case %d: script %v, retry %d, %d resumes: started %d times with max_attempts %d and %d times without; want %d",
				seed, i, script, retry, resumes, got, limit, free, want)
		}
		if free > limit {
			capped++
		}
		reached[script[0]]++
	}
	if capped < 50 || len(reached) < 6 {
		t.Fatalf("only %d of 300 cases met the cap, first outcomes %v", capped, reached)
	}
}

// startsOf plays script (one outcome per attempt) on a one-stage pipeline,
// resuming up to resumes times, and counts the attempts that started.
func (h *harness) startsOf(t *testing.T, retry, limit, resumes int, script []string) int {
	t.Helper()
	ctx := context.Background()
	extra := fmt.Sprintf(", retry: %d", retry)
	if limit > 0 {
		extra += fmt.Sprintf(", max_attempts: %d", limit)
	}
	h.add("name: p\nstages:\n"+agentStage("r", extra), false)
	played := 0
	h.ex.stepFor = func(stage.Job) string {
		h.ex.mu.Lock()
		defer h.ex.mu.Unlock()
		played++
		return script[min(played, len(script))-1]
	}
	id := h.start("p")
	for {
		// Run until the run settles or the stage waits, then pass the wait.
		loopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		idle := func(ctx context.Context) bool {
			stages, err := h.eng.Store.ListStages(ctx, id)
			return err == nil && stages[0].State == store.StagePending && stages[0].LimitedUntil != nil && stages[0].LimitedUntil.After(h.now)
		}
		err := h.eng.Loop(loopCtx, LoopOptions{Only: map[int64]bool{id: true}, UntilIdle: true, Done: idle})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		h.eng.wg.Wait()
		h.now = h.now.Add(2 * time.Minute)
		run, err := h.eng.Store.GetRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if run.State == store.RunRunning {
			continue
		}
		if run.State == store.RunSucceeded || run.State == store.RunSkipped || resumes == 0 {
			break
		}
		resumes--
		if _, err := h.eng.Resume(ctx, id, ""); err != nil {
			if limit == 0 {
				t.Fatal(err)
			}
			break
		}
	}
	attempts, err := h.eng.Store.ListAttempts(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return len(slices.DeleteFunc(attempts, func(a store.Attempt) bool { return a.State == store.AttemptDeferred }))
}
