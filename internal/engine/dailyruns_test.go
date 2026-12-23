package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/store"
)

// Events beyond the day's ceiling stay queued, with run slots still free,
// and start on the next UTC day.
func TestEventsOverTheDailyCeilingWaitForTheNextDay120(t *testing.T) {
	h := newHarness(t, nil)
	h.now = time.Date(2026, 12, 23, 23, 50, 0, 0, time.UTC)
	h.add("name: ev\nevents: {max_queued: 9}\nmax_running: 9\nmax_runs_per_day: 2\nstages:\n  - {id: a, cmd: x}\n", true)
	for _, key := range []string{"one", "two", "three"} {
		if _, err := h.trigger(key, "x"); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	start := func(want int) {
		t.Helper()
		before, _, err := h.eng.Store.RunSlots(ctx, "ev")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.eng.startEvents(ctx, "", false, 0); err != nil {
			t.Fatal(err)
		}
		if after, _, err := h.eng.Store.RunSlots(ctx, "ev"); err != nil || after-before != want {
			t.Fatalf("started %d runs, %v; want %d", after-before, err, want)
		}
	}
	start(2)
	start(0)
	st, err := h.eng.Status(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if p := st.Pipelines[0]; p.MaxRunsPerDay != 2 || p.RunsToday != 2 || p.QueuedEvents != 1 {
		t.Errorf("status max_runs_per_day %d, runs_today %d, queued %d; want 2, 2, 1", p.MaxRunsPerDay, p.RunsToday, p.QueuedEvents)
	}
	h.now = h.now.Add(20 * time.Minute)
	start(1)
}

// A due schedule waits for the next day too, and fires once then.
func TestScheduleOverTheDailyCeilingStaysDue120(t *testing.T) {
	h := newHarness(t, nil)
	h.now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	h.add("name: p\nschedule: {interval: 1h}\nmax_running: 3\nmax_runs_per_day: 1\nstages:\n  - {id: a, cmd: x}\n", true)
	h.runToEnd(h.start("p"))
	ctx := context.Background()
	runs := func() int {
		t.Helper()
		if err := h.eng.schedule(ctx); err != nil {
			t.Fatal(err)
		}
		all, err := h.eng.Store.ListRuns(ctx, "p", 10)
		if err != nil {
			t.Fatal(err)
		}
		return len(all)
	}
	if n := runs(); n != 1 {
		t.Fatalf("%d runs after a due slot on a full day, want the first only", n)
	}
	h.now = h.now.Add(12 * time.Hour)
	if n := runs(); n != 2 {
		t.Fatalf("%d runs on the next day, want 2", n)
	}
	if n := runs(); n != 2 {
		t.Fatalf("%d runs after the slot fired, want 2", n)
	}
}

// A failed run counts, and so does a resume: it runs stages again.
func TestResumesCountAgainstTheDailyCeiling120(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail", "fail", "fail"}})
	h.now = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	h.add("name: p\nmax_runs_per_day: 2\nstages:\n  - {id: a, cmd: x}\n", true)
	id := h.start("p")
	h.runToEnd(id)
	ctx := context.Background()
	if _, err := h.eng.Resume(ctx, id, ""); err != nil {
		t.Fatalf("the day's second start: %v", err)
	}
	if d := h.runToEnd(id); d.State != store.RunFailed {
		t.Fatalf("resumed run %s, want failed", d.State)
	}
	if _, err := h.eng.Resume(ctx, id, ""); !errors.Is(err, store.ErrActiveRun) || !strings.Contains(err.Error(), "max_runs_per_day 2") {
		t.Errorf("a resume over the ceiling: %v", err)
	}
	if _, err := h.eng.StartRun(ctx, "p", "manual"); !errors.Is(err, store.ErrActiveRun) || !strings.Contains(err.Error(), "max_runs_per_day 2") {
		t.Errorf("a new run over the ceiling: %v", err)
	}
	h.now = h.now.Add(12 * time.Hour)
	if _, err := h.eng.Resume(ctx, id, ""); err != nil {
		t.Errorf("a resume on the next day: %v", err)
	}
}
