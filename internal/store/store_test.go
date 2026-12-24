package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A home created by an earlier binary must gain every later table when a
// newer binary opens it. The version-1 schema is frozen as shipped, so
// editing an already-applied migration (instead of adding one) fails here.
func TestOpenUpgradesAnExistingVersion1Home(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stagehand.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	v1, err := os.ReadFile("testdata/schema-v1.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(v1)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	db.Close()

	s, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.PendingCleanups(context.Background()); err != nil {
		t.Fatalf("pending cleanups on an upgraded home: %v", err)
	}
	// The upgrade also drops the one-running-run index (#55).
	checkRunLimit(t, s)
}

// A fresh home enforces max_running on every way a run becomes running.
func TestRunLimitHoldsForNewEventAndResumedRuns(t *testing.T) {
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkRunLimit(t, s)
}

// checkRunLimit fills a max_running of 2 with a new run and an event run,
// then shows a third run, event run and resume are each refused until one
// settles; a cap lowered by a pipeline replacement applies to the very next
// admission; and schedules coalesce inside the admission transaction.
func checkRunLimit(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := s.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", Enabled: true, CreatedAt: base, UpdatedAt: base, MaxRunning: 2}); err != nil {
		t.Fatal(err)
	}
	setCap := func(n int) {
		t.Helper()
		p, err := s.GetPipeline(ctx, "p")
		if err != nil {
			t.Fatal(err)
		}
		p.MaxRunning = n
		if err := s.UpdatePipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	r := Run{Pipeline: "p", Trigger: "manual", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: base}
	first, err := s.CreateRun(ctx, r, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	var events []Event
	for _, key := range []string{"k1", "k2"} {
		ev, _, err := s.InsertEvent(ctx, Event{Pipeline: "p", Key: key, Source: "http", ReceivedAt: base, PayloadPath: "/" + key}, 5, func() error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, ev)
	}
	er := r
	er.Trigger = "event"
	if _, err := s.CreateEventRun(ctx, er, []string{"a"}, events[0].ID); err != nil {
		t.Fatalf("event run in the second slot: %v", err)
	}
	if _, err := s.CreateRun(ctx, r, []string{"a"}); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("third run under max_running 2: %v; want ErrActiveRun", err)
	}
	if _, err := s.CreateEventRun(ctx, er, []string{"a"}, events[1].ID); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("third event run under max_running 2: %v; want ErrActiveRun", err)
	}
	if ev, err := s.OldestQueuedEvent(ctx, "p"); err != nil || ev == nil || ev.ID != events[1].ID {
		t.Fatalf("refused event %+v, %v; want it still queued", ev, err)
	}
	if ids, err := s.ActiveRunIDs(ctx, "p"); err != nil || len(ids) != 2 || ids[0] != first {
		t.Fatalf("active runs %v, %v; want two, oldest %d first", ids, err, first)
	}
	if err := s.FinishRun(ctx, first, RunFailed, "a", "boom", nil, base); err != nil {
		t.Fatal(err)
	}
	// A replacement lowering the cap to 1 holds at once: one run is still
	// running, so the freed slot is gone.
	setCap(1)
	if _, err := s.CreateRun(ctx, r, []string{"a"}); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("run after the cap dropped to 1: %v; want ErrActiveRun", err)
	}
	setCap(2)
	third, err := s.CreateRun(ctx, r, []string{"a"})
	if err != nil {
		t.Fatalf("run in a freed slot: %v", err)
	}
	if err := s.ResumeRun(ctx, first, &base, []StageReset{{StageID: "a"}}, time.Now()); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("resume into a full pipeline: %v; want ErrActiveRun", err)
	}
	if err := s.FinishRun(ctx, third, RunCancelled, "", "", nil, base); err != nil {
		t.Fatal(err)
	}
	if err := s.ResumeRun(ctx, first, &base, []StageReset{{StageID: "a"}}, time.Now()); err != nil {
		t.Fatalf("resume into a freed slot: %v", err)
	}
}

// A scheduled run is admitted only beside no other running scheduled run,
// whatever the free slots, for a new run and a resume alike; and a refused
// scheduled run leaves the pipeline's next due time where it was, so the
// slot is not lost.
func TestScheduledRunsCoalesceInsideTheAdmissionTransaction(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := s.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", Enabled: true, NextDueAt: &base, CreatedAt: base, UpdatedAt: base, MaxRunning: 3}); err != nil {
		t.Fatal(err)
	}
	sr := Run{Pipeline: "p", Trigger: "schedule", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: base}
	next := base.Add(time.Hour)
	old, err := s.CreateScheduledRun(ctx, sr, []string{"a"}, DueSlot{Due: base, Next: next})
	if err != nil {
		t.Fatal(err)
	}
	dueAt := func() time.Time {
		t.Helper()
		p, err := s.GetPipeline(ctx, "p")
		if err != nil || p.NextDueAt == nil {
			t.Fatalf("pipeline %+v, %v", p, err)
		}
		return *p.NextDueAt
	}
	if !dueAt().Equal(next) {
		t.Fatalf("next due %v after the scheduled run; want %v", dueAt(), next)
	}
	if err := s.FinishRun(ctx, old, RunFailed, "a", "boom", nil, base); err != nil {
		t.Fatal(err)
	}
	later := next.Add(time.Hour)
	if _, err := s.CreateScheduledRun(ctx, sr, []string{"a"}, DueSlot{Due: next, Next: later}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateScheduledRun(ctx, sr, []string{"a"}, DueSlot{Due: later, Next: later.Add(time.Hour)}); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("second scheduled run with free slots: %v; want ErrActiveRun", err)
	}
	if !dueAt().Equal(later) {
		t.Fatalf("a refused scheduled run moved next due to %v; want %v", dueAt(), later)
	}
	if err := s.ResumeRun(ctx, old, &base, []StageReset{{StageID: "a"}}, time.Now()); !errors.Is(err, ErrActiveRun) || strings.Contains(err.Error(), "max_running") {
		t.Fatalf("resumed scheduled run beside a running one: %v; want ErrActiveRun naming the scheduled run, not the cap", err)
	}
	mr := sr
	mr.Trigger = "manual"
	if _, err := s.CreateRun(ctx, mr, []string{"a"}); err != nil {
		t.Fatalf("manual run beside the scheduled one: %v", err)
	}
	if _, err := s.CreateRun(ctx, sr, []string{"a"}); err == nil {
		t.Fatal("CreateRun took a scheduled run without its slot; want an error")
	}
}

// A run is admitted only from the registration it was built from: a
// scheduler pass whose pipeline was replaced (new spec, or the same spec from
// another source directory), rescheduled or disabled in between records
// neither run nor skip and leaves the due time alone; an event run built from
// a replaced or disabled registration is refused and its event stays queued.
func TestStaleRegistrationAdmitsNothing(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	due := base.Add(time.Hour)
	if err := s.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("y"), SpecHash: "h2", SourceDir: "/new", Enabled: true, NextDueAt: &due, CreatedAt: base, UpdatedAt: base, MaxRunning: 3}); err != nil {
		t.Fatal(err)
	}
	current := Run{Pipeline: "p", Trigger: "schedule", SpecYAML: []byte("y"), SpecHash: "h2", SourceDir: "/new", CreatedAt: base}
	oldSpec, oldDir := current, current
	oldSpec.SpecYAML, oldSpec.SpecHash = []byte("x"), "h"
	oldDir.SourceDir = "/old"
	tomorrow := base.Add(24 * time.Hour)
	for name, c := range map[string]struct {
		r    Run
		slot DueSlot
	}{
		"old spec":     {oldSpec, DueSlot{Due: due, Next: tomorrow}},
		"old dir":      {oldDir, DueSlot{Due: due, Next: tomorrow}},
		"old due time": {current, DueSlot{Due: base, Next: tomorrow}},
	} {
		if _, err := s.CreateScheduledRun(ctx, c.r, []string{"a"}, c.slot); !errors.Is(err, ErrStale) {
			t.Errorf("%s: run %v; want ErrStale", name, err)
		}
		if _, err := s.CreateSkippedRun(ctx, c.r, []string{"a"}, tomorrow, c.slot); !errors.Is(err, ErrStale) {
			t.Errorf("%s: skip %v; want ErrStale", name, err)
		}
	}
	p, err := s.GetPipeline(ctx, "p")
	if err != nil || p.NextDueAt == nil || !p.NextDueAt.Equal(due) {
		t.Fatalf("pipeline %+v, %v; want next due still %v", p, err, due)
	}
	if runs, err := s.ListRuns(ctx, "p", 10); err != nil || len(runs) != 0 {
		t.Fatalf("runs %+v, %v; want none", runs, err)
	}
	ev, _, err := s.InsertEvent(ctx, Event{Pipeline: "p", Key: "k", Source: "http", ReceivedAt: base, PayloadPath: "/k"}, 5, func() error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for name, r := range map[string]Run{"old spec": oldSpec, "old dir": oldDir} {
		r.Trigger = "event"
		if _, err := s.CreateEventRun(ctx, r, []string{"a"}, ev.ID); !errors.Is(err, ErrStale) {
			t.Errorf("event run from the %s: %v; want ErrStale", name, err)
		}
	}
	p.Enabled = false
	if err := s.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateScheduledRun(ctx, current, []string{"a"}, DueSlot{Due: due, Next: tomorrow}); !errors.Is(err, ErrStale) {
		t.Errorf("scheduled run after a disable: %v; want ErrStale", err)
	}
	er := current
	er.Trigger = "event"
	if _, err := s.CreateEventRun(ctx, er, []string{"a"}, ev.ID); !errors.Is(err, ErrStale) {
		t.Errorf("event run after a disable: %v; want ErrStale", err)
	}
	if q, err := s.OldestQueuedEvent(ctx, "p"); err != nil || q == nil || q.ID != ev.ID {
		t.Errorf("event %+v, %v; want it still queued", q, err)
	}
}

// Two intakes of the same event can both pass the engine's early duplicate
// check (slow request bodies overlap). The insert itself must then answer
// "duplicate" for the second, without placing its payload.
func TestInsertEventIsIdempotentInsideTheTransaction(t *testing.T) {
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ev := Event{Pipeline: "p", Key: "k", Source: "http", ReceivedAt: time.Now(), PayloadPath: "/a"}
	placed := 0
	place := func() error { placed++; return nil }
	first, dup, err := s.InsertEvent(context.Background(), ev, 5, place)
	if err != nil || dup {
		t.Fatalf("first: dup=%v err=%v", dup, err)
	}
	ev.PayloadPath = "/b"
	second, dup, err := s.InsertEvent(context.Background(), ev, 5, place)
	if err != nil || !dup || second.ID != first.ID || second.PayloadPath != "/a" {
		t.Fatalf("second: %+v dup=%v err=%v; want the first event as a duplicate", second, dup, err)
	}
	if placed != 1 {
		t.Errorf("payload placed %d times", placed)
	}
}

// A slot a usage limit skips is recorded while another run of the pipeline
// is running: it never exists as running itself, and it moves the
// pipeline's next due time. The pipeline's limit is the latest end as a
// time, even where RFC 3339 text sorts it first (a trimmed fraction:
// "11:00:00.5Z" < "11:00:00Z").
func TestSkippedRunsAndPipelineLimitedUntil(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	if err := s.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", Enabled: true, NextDueAt: &base, CreatedAt: base, UpdatedAt: base}); err != nil {
		t.Fatal(err)
	}
	r := Run{Pipeline: "p", Trigger: "schedule", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: base}
	if _, err := s.CreateScheduledRun(ctx, r, []string{"a"}, DueSlot{Due: base, Next: base}); err != nil {
		t.Fatal(err)
	}
	later := base.Add(time.Hour + 500*time.Millisecond)
	earlier := base.Add(time.Hour)
	due := base
	for i, until := range []time.Time{later, earlier} {
		next := base.Add(time.Duration(i+1) * time.Hour)
		id, err := s.CreateSkippedRun(ctx, r, []string{"a"}, until, DueSlot{Due: due, Next: next})
		if err != nil {
			t.Fatalf("skipped run beside a running one: %v", err)
		}
		due = next
		got, err := s.GetRun(ctx, id)
		if err != nil || got.State != RunSkipped || got.HaltReason != UsageLimitReason(until) || got.LimitedUntil == nil ||
			!got.LimitedUntil.Equal(until) || got.FinishedAt == nil {
			t.Fatalf("skipped run %+v, %v", got, err)
		}
		if p, err := s.GetPipeline(ctx, "p"); err != nil || p.NextDueAt == nil || !p.NextDueAt.Equal(next) {
			t.Fatalf("next due %v, %v; want %v", p.NextDueAt, err, next)
		}
	}
	if until, err := s.PipelineLimitedUntil(ctx, "p"); err != nil || until == nil || !until.Equal(later) {
		t.Errorf("pipeline limited until %v, %v; want %v", until, err, later)
	}
	if until, err := s.PipelineLimitedUntil(ctx, "other"); err != nil || until != nil {
		t.Errorf("pipeline without limits: %v, %v", until, err)
	}
}

// The skipped run and the next due time are one write: when the next due
// time cannot be written, no skipped run is left behind (or the next poll
// would record the same slot again).
func TestSkippedRunIsNotRecordedWhenNextDueFails(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	r := Run{Pipeline: "gone", Trigger: "schedule", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: base}
	if _, err := s.CreateSkippedRun(ctx, r, []string{"a"}, base.Add(time.Hour), DueSlot{Due: base, Next: base.Add(time.Hour)}); err == nil {
		t.Fatal("recorded a skipped slot for a pipeline whose next due time cannot be written")
	}
	if runs, err := s.ListRuns(ctx, "gone", 10); err != nil || len(runs) != 0 {
		t.Fatalf("runs %+v, %v; want none", runs, err)
	}
}

// Concurrent starts, through two handles as two processes have, cannot pass
// the ceiling; refused ones are not counted; and it survives a reopen.
func TestDailyCeilingHoldsAcrossConcurrentStartsAndRestarts120(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stagehand.db")
	open := func() *Store {
		s, err := Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	day := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	a, b := open(), open()
	if err := a.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", Enabled: true, CreatedAt: day, UpdatedAt: day, MaxRunning: 64, MaxRunsPerDay: 5}); err != nil {
		t.Fatal(err)
	}
	start := func(s *Store, at time.Time) error {
		_, err := s.CreateRun(ctx, Run{Pipeline: "p", Trigger: "manual", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: at}, []string{"a"})
		return err
	}
	var started, refused atomic.Int64
	var wg sync.WaitGroup
	for i := range 24 {
		s := []*Store{a, b}[i%2]
		wg.Go(func() {
			switch err := start(s, day); {
			case err == nil:
				started.Add(1)
			case errors.Is(err, ErrActiveRun):
				refused.Add(1)
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if started.Load() != 5 || refused.Load() != 19 {
		t.Fatalf("started %d, refused %d; want 5 and 19", started.Load(), refused.Load())
	}
	a.Close()
	b.Close()
	s := open()
	defer s.Close()
	if n, err := s.StartsOn(ctx, "p", day); err != nil || n != 5 {
		t.Errorf("counted %d starts, %v; want 5: refused ones do not count", n, err)
	}
	if err := start(s, day.Add(14*time.Hour)); !errors.Is(err, ErrActiveRun) {
		t.Errorf("a start later that day, after a reopen: %v; want ErrActiveRun", err)
	}
	if err := start(s, day.Add(15*time.Hour)); err != nil {
		t.Errorf("the first start of the next UTC day: %v", err)
	}
}

// Of two limits a run can have, the older one from before a resume and the one
// that just ended a stage, the later one still in force is kept (#150).
func TestFinishRunKeepsTheLaterLimitInForce150(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	at := func(h int) *time.Time { t := now.Add(time.Duration(h) * time.Hour); return &t }
	for name, c := range map[string]struct{ old, until, want *time.Time }{
		"none":                    {nil, nil, nil},
		"only the new one":        {nil, at(2), at(2)},
		"old in force":            {at(2), nil, at(2)},
		"old over":                {at(-1), nil, nil},
		"old ends now":            {at(0), nil, nil},
		"both, the new is later":  {at(1), at(2), at(2)},
		"both, the old is later":  {at(2), at(1), at(2)},
		"new over, old in force":  {at(1), at(-1), at(1)},
		"new over, old over more": {at(-2), at(-1), at(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := Open(ctx, filepath.Join(t.TempDir(), "stagehand.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if err := s.InsertPipeline(ctx, Pipeline{Name: "p", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			id, err := s.CreateRun(ctx, Run{Pipeline: "p", Trigger: "manual", SpecYAML: []byte("x"), SpecHash: "h", SourceDir: "/", CreatedAt: now}, []string{"a"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.ExecContext(ctx, `UPDATE runs SET limited_until=? WHERE id=?`, fmtLimitTimePtr(c.old), id); err != nil {
				t.Fatal(err)
			}
			if err := s.FinishRun(ctx, id, RunFailed, "a", "x", c.until, now); err != nil {
				t.Fatal(err)
			}
			got, err := s.PipelineLimitedUntil(ctx, "p")
			if err != nil || (got == nil) != (c.want == nil) || got != nil && !got.Equal(*c.want) {
				t.Errorf("limit %v, %v; want %v", got, err, c.want)
			}
		})
	}
}
