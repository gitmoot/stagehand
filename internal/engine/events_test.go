package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/shellexec"
	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
	"github.com/gitmoot/stagehand/internal/store"
)

const eventPipeline = "name: ev\nevents: {max_queued: 3}\nstages:\n  - {id: a, cmd: x}\n"

func (h *harness) trigger(key, body string) (EventResult, error) {
	h.t.Helper()
	return h.eng.Trigger(context.Background(), EventRequest{Pipeline: "ev", Key: key, Source: SourceCLI, Payload: strings.NewReader(body), MaxBytes: 1 << 20})
}

func (h *harness) drain() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, UntilIdle: true}); err != nil {
		h.t.Fatal(err)
	}
}

func TestSameEventIDYieldsOneRun(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	first, err := h.trigger("deck-42", "one")
	if err != nil || first.Duplicate {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := h.trigger("deck-42", "retried body")
	if err != nil || !second.Duplicate || second.Event.ID != first.Event.ID {
		t.Fatalf("retry: %+v %v; want the first event back as a duplicate", second, err)
	}
	h.drain()
	// A retry after the run finished is still a duplicate.
	if third, err := h.trigger("deck-42", "late"); err != nil || !third.Duplicate {
		t.Fatalf("late retry: %+v %v", third, err)
	}
	runs, _ := h.eng.Runs(context.Background(), "ev", 10)
	if len(runs) != 1 || h.ex.callCount("a") != 1 {
		t.Fatalf("%d runs, %d executions; want exactly one", len(runs), h.ex.callCount("a"))
	}
}

// A burst: events beyond max_queued are refused and nothing is stored for
// them; every accepted event runs exactly once, one run at a time.
func TestBurstIsBoundedAndEveryAcceptedEventRunsOnce(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	var accepted, refused int
	for i := range 10 {
		_, err := h.trigger("", strings.Repeat("x", i))
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, store.ErrQueueFull):
			refused++
		default:
			t.Fatal(err)
		}
	}
	if accepted != 3 || refused != 7 {
		t.Fatalf("accepted %d, refused %d; want 3 and 7", accepted, refused)
	}
	files, _ := os.ReadDir(h.eng.payloadDir())
	if len(files) != 3 {
		t.Errorf("%d payload files; refused events must leave nothing", len(files))
	}
	h.drain()
	runs, _ := h.eng.Runs(context.Background(), "ev", 10)
	if len(runs) != 3 || h.ex.callCount("a") != 3 {
		t.Fatalf("%d runs, %d executions; want 3", len(runs), h.ex.callCount("a"))
	}
	for _, r := range runs {
		if r.State != store.RunSucceeded || r.Trigger != "event" || r.Event == nil {
			t.Errorf("run %+v", r)
		}
	}
	// Queue has room again.
	if _, err := h.trigger("", "after"); err != nil {
		t.Errorf("after draining: %v", err)
	}
}

func TestEventRunsNeverOverlapWithinAPipeline(t *testing.T) {
	h := newHarness(t, nil)
	lim := &limitedExec{}
	h.eng.Executors[spec.KindShell] = &overlapExec{inner: lim}
	h.add(eventPipeline, true)
	for range 3 {
		if _, err := h.trigger("", "x"); err != nil {
			t.Fatal(err)
		}
	}
	h.drain()
	if lim.overlap || lim.ran != 3 {
		t.Fatalf("overlap=%v ran=%d", lim.overlap, lim.ran)
	}
}

// peakExec records the most stages running at once. The first want stages
// block until all of them run together (a shared gate opens at want), so the
// peak never depends on timing; a stage that sees the gate stay shut for 10s
// records timedOut and the test fails rather than passing on a lucky run.
type peakExec struct {
	want         int
	mu           sync.Mutex
	active, peak int
	ran          int
	timedOut     bool
	gate         chan struct{}
	once         sync.Once
}

func (p *peakExec) Execute(ctx context.Context, job stage.Job) stage.Result {
	p.mu.Lock()
	if p.gate == nil {
		p.gate = make(chan struct{})
	}
	gate := p.gate
	p.active++
	p.peak = max(p.peak, p.active)
	p.ran++
	if p.active >= p.want {
		p.once.Do(func() { close(gate) })
	}
	p.mu.Unlock()
	defer func() { p.mu.Lock(); p.active--; p.mu.Unlock() }()
	select {
	case <-gate:
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		p.mu.Lock()
		p.timedOut = true
		p.mu.Unlock()
	}
	return stage.Result{Outcome: stage.Succeeded}
}

// max_running: 3 runs queued events of one pipeline three at a time, never
// more, and every event still runs exactly once (#55).
func TestMaxRunningRunsEventsConcurrentlyUpToTheLimit(t *testing.T) {
	h := newHarness(t, nil)
	pe := &peakExec{want: 3}
	h.eng.Executors[spec.KindShell] = pe
	h.add("name: ev\nmax_running: 3\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	for range 7 {
		if _, err := h.trigger("", "x"); err != nil {
			t.Fatal(err)
		}
	}
	h.drain()
	if pe.timedOut || pe.peak != 3 || pe.ran != 7 {
		t.Fatalf("peak %d concurrent, %d ran, gate timed out %v; want 3, 7, false", pe.peak, pe.ran, pe.timedOut)
	}
	runs, _ := h.eng.Runs(context.Background(), "ev", 10)
	if len(runs) != 7 {
		t.Fatalf("%d runs, want 7", len(runs))
	}
	for _, r := range runs {
		if r.State != store.RunSucceeded {
			t.Errorf("run %d %s", r.ID, r.State)
		}
	}
}

// A standalone trigger --wait (no serve) dispatches only its own event and
// older ones, and once its event has a run advances only that run: with free
// slots it must neither start newer events nor run other runs of the
// pipeline (here a manual run created before it and one after it), and then
// wait for them before returning (#55 review).
func TestWaitingForAnEventLeavesOtherWorkAlone(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nmax_running: 4\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	var ids []int64
	for range 3 {
		res, err := h.trigger("", "x")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.Event.ID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	before := h.start("ev")
	if _, err := h.eng.startEvents(ctx, "ev", false, ids[0]); err != nil {
		t.Fatal(err)
	}
	after := h.start("ev")
	settled := func(ctx context.Context) bool {
		ev, err := h.eng.Store.GetEvent(ctx, ids[0])
		if err != nil || ev.State != store.EventStarted {
			return false
		}
		r, err := h.eng.Store.GetRun(ctx, ev.RunID)
		return err == nil && r.State != store.RunRunning
	}
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: ids[0], Done: settled, UntilIdle: true}); err != nil {
		t.Fatal(err)
	}
	if !settled(ctx) {
		t.Fatal("the awaited event's run did not settle")
	}
	for _, id := range ids[1:] {
		if ev, err := h.eng.Store.GetEvent(ctx, id); err != nil || ev.State != store.EventQueued {
			t.Errorf("newer event %d %+v, %v; want it left queued", id, ev, err)
		}
	}
	for _, id := range []int64{before, after} {
		if r, err := h.eng.Store.GetRun(ctx, id); err != nil || r.State != store.RunRunning {
			t.Errorf("manual run %+v, %v; want it untouched", r, err)
		}
	}
	if n := h.ex.callCount("a"); n != 1 {
		t.Errorf("%d stage executions; want only the awaited run's", n)
	}
}

// A standalone trigger --wait on a full pipeline launches only the oldest
// running run (the next slot to free), not every slot holder: the newer
// manual run never starts, so the waiter does not wait for it (#55 review).
func TestWaitingOnAFullPipelineStartsOnlyTheNextSlotToFree(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	oldest, newer := h.start("ev"), h.start("ev")
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)}); err != nil {
		t.Fatal(err)
	}
	if r, err := h.eng.Store.GetRun(ctx, oldest); err != nil || r.State != store.RunSucceeded {
		t.Errorf("oldest run %+v, %v; want it run to free the slot", r, err)
	}
	if r, err := h.eng.Store.GetRun(ctx, newer); err != nil || r.State != store.RunRunning {
		t.Errorf("newer run %+v, %v; want it untouched", r, err)
	}
	if n := h.ex.callCount("a"); n != 2 {
		t.Errorf("%d stage executions; want the oldest run's and the awaited run's", n)
	}
}

// Once the awaited run is admitted, a stage the waiter started for another
// run still folds and honours a cancel request (#55 review).
func TestWaitingKeepsHonouringCancelForStagesItStarted(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"hang", "ok"}})
	h.ex.started = make(chan string, 4)
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	oldest, newer := h.start("ev"), h.start("ev")
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)})
	}()
	h.awaitStart(ctx, done, "the oldest run's stage")
	if err := h.eng.Store.FinishRun(ctx, newer, store.RunFailed, "", "settled elsewhere", nil, h.now); err != nil {
		t.Fatal(err)
	}
	h.awaitStart(ctx, done, "the awaited run's stage in the freed slot")
	if err := h.eng.Cancel(ctx, oldest); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("loop: %v; want it to stop the cancelled stage and return", err)
	}
	if r, err := h.eng.Store.GetRun(ctx, oldest); err != nil || r.State != store.RunCancelled {
		t.Errorf("oldest run %+v, %v; want cancelled", r, err)
	}
}

// A cancel already requested frees its slot before the waiter decides what
// to launch: the awaited event takes that slot and the other running run is
// never started (#55 review).
func TestWaitingUsesASlotAPendingCancelFrees(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	oldest, newer := h.start("ev"), h.start("ev")
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.eng.Cancel(ctx, newer); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)}); err != nil {
		t.Fatal(err)
	}
	if r, err := h.eng.Store.GetRun(ctx, newer); err != nil || r.State != store.RunCancelled {
		t.Errorf("cancelled run %+v, %v; want cancelled", r, err)
	}
	if r, err := h.eng.Store.GetRun(ctx, oldest); err != nil || r.State != store.RunRunning {
		t.Errorf("oldest run %+v, %v; want it never started", r, err)
	}
	if n := h.ex.callCount("a"); n != 1 {
		t.Errorf("%d stage executions; want only the awaited run's", n)
	}
}

// A run the waiter no longer launches for still settles once nothing in it
// can run: its failed stage's dependents are skipped and its slot frees,
// instead of the run staying running (#55 review).
func TestWaitingSettlesARunThatCanNoLongerProgress(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail-later", "ok"}})
	h.ex.started = make(chan string, 8)
	h.ex.release = make(chan struct{})
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n  - {id: b, cmd: x, needs: [a]}\n", true)
	oldest, newer := h.start("ev"), h.start("ev")
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)})
	}()
	h.awaitStart(ctx, done, "the oldest run's stage a")
	if err := h.eng.Cancel(ctx, newer); err != nil {
		t.Fatal(err)
	}
	h.awaitStart(ctx, done, "the awaited run's stage a in the freed slot")
	close(h.ex.release) // the oldest run's a fails; its b can never run
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if r, err := h.eng.Store.GetRun(ctx, oldest); err != nil || r.State != store.RunFailed {
		t.Errorf("oldest run %+v, %v; want failed, not left holding a slot", r, err)
	}
	if running, _, err := h.eng.Store.RunSlots(ctx, "ev"); err != nil || running != 0 {
		t.Errorf("%d runs still running, %v; want 0", running, err)
	}
}

// A waiter that admits an older event alongside its own runs it to the end,
// in order, even when its own run settles first; a newer event stays queued
// (#55 review).
func TestWaitingDrainsOlderEventsItAdmits(t *testing.T) {
	h := newHarness(t, nil)
	h.ex.release = make(chan struct{})
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n  - {id: b, cmd: x, needs: [a]}\n", true)
	var ids []int64
	for range 3 {
		res, err := h.trigger("", "x")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.Event.ID)
	}
	h.ex.stepFor = func(job stage.Job) string { // gate the older event's stage a
		if ev, err := h.eng.Store.GetEvent(context.Background(), ids[0]); err == nil && job.RunID == ev.RunID && job.Stage.ID == "a" {
			return "ok-later"
		}
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: ids[1], Done: h.eventSettled(ids[1])})
	}()
	for settled := h.eventSettled(ids[1]); !settled(ctx); time.Sleep(5 * time.Millisecond) {
		select {
		case err := <-done:
			t.Fatalf("loop ended (%v) before the awaited run settled", err)
		case <-ctx.Done():
			t.Fatal("the awaited run never settled")
		default:
		}
	}
	close(h.ex.release) // the older event's stage a finishes only now
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range ids[:2] {
		ev, err := h.eng.Store.GetEvent(ctx, id)
		if err != nil || ev.State != store.EventStarted {
			t.Fatalf("event %d %+v, %v; want started", id, ev, err)
		}
		if r, err := h.eng.Store.GetRun(ctx, ev.RunID); err != nil || r.State != store.RunSucceeded {
			t.Errorf("event %d run %+v, %v; want succeeded, not stranded", id, r, err)
		}
	}
	if ev, err := h.eng.Store.GetEvent(ctx, ids[2]); err != nil || ev.State != store.EventQueued {
		t.Errorf("newer event %+v, %v; want queued", ev, err)
	}
}

// A resumed run of an older event is not part of a later waiter's drain:
// with a free slot the waiter runs its own event and leaves the resume to
// the dispatcher (#55 review).
func TestWaitingLeavesAResumedOlderEventAlone(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail", "ok"}})
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	older, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: older.Event.ID, Done: h.eventSettled(older.Event.ID)}); err != nil {
		t.Fatal(err)
	}
	ev, err := h.eng.Store.GetEvent(ctx, older.Event.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.eng.Resume(ctx, ev.RunID, ""); err != nil {
		t.Fatal(err)
	}
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)}); err != nil {
		t.Fatal(err)
	}
	if r, err := h.eng.Store.GetRun(ctx, ev.RunID); err != nil || r.State != store.RunRunning {
		t.Errorf("resumed run %+v, %v; want it left running for the dispatcher", r, err)
	}
	if n := h.ex.callCount("a"); n != 2 {
		t.Errorf("%d stage executions; want the older event's first attempt and the awaited run's", n)
	}
}

// A run the drain admitted stops being its work once it settles: resumed
// while the waiter is still running its own event, it keeps its id but is
// left to the dispatcher (#55 review).
func TestWaitingLeavesARunResumedDuringTheDrain(t *testing.T) {
	h := newHarness(t, nil)
	h.ex.release = make(chan struct{})
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	older, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	runOf := func(id int64) int64 {
		ev, err := h.eng.Store.GetEvent(context.Background(), id)
		if err != nil {
			return 0
		}
		return ev.RunID
	}
	h.ex.stepFor = func(job stage.Job) string {
		switch job.RunID {
		case runOf(older.Event.ID):
			return "fail"
		case runOf(res.Event.ID):
			return "ok-later" // still executing while the older run is resumed
		}
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)})
	}()
	resumed := false
	for !resumed {
		if r, err := h.eng.Store.GetRun(ctx, runOf(older.Event.ID)); err == nil && r.State == store.RunFailed {
			if _, err := h.eng.Resume(ctx, r.ID, ""); err != nil {
				t.Fatal(err)
			}
			resumed = true
			continue
		}
		select {
		case err := <-done:
			t.Fatalf("loop ended (%v) before the older run failed", err)
		case <-ctx.Done():
			t.Fatal("the older run never failed")
		case <-time.After(5 * time.Millisecond):
		}
	}
	close(h.ex.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if r, err := h.eng.Store.GetRun(ctx, runOf(older.Event.ID)); err != nil || r.State != store.RunRunning {
		t.Errorf("resumed run %+v, %v; want it left running for the dispatcher", r, err)
	}
	if n := h.ex.callCount("a"); n != 2 {
		t.Errorf("%d stage executions; want the older run's first attempt and the awaited run's", n)
	}
}

// The awaited run stays the waiter's work when it is resumed during the
// drain: the resume runs, and the waiter returns once it and the older run
// it admitted have ended, instead of waiting on a run nobody executes (#55
// review).
func TestWaitingRunsTheAwaitedRunWhenItIsResumed(t *testing.T) {
	h := newHarness(t, nil)
	h.ex.release = make(chan struct{})
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	older, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	runOf := func(id int64) int64 {
		ev, err := h.eng.Store.GetEvent(context.Background(), id)
		if err != nil {
			return 0
		}
		return ev.RunID
	}
	h.ex.stepFor = func(job stage.Job) string {
		switch job.RunID {
		case runOf(older.Event.ID):
			return "ok-later" // still running while the target is resumed
		case runOf(res.Event.ID):
			if job.Attempt == 1 {
				return "fail"
			}
		}
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)})
	}()
	for resumed := false; !resumed; {
		if r, err := h.eng.Store.GetRun(ctx, runOf(res.Event.ID)); err == nil && r.State == store.RunFailed {
			if _, err := h.eng.Resume(ctx, r.ID, ""); err != nil {
				t.Fatal(err)
			}
			resumed = true
			continue
		}
		select {
		case err := <-done:
			t.Fatalf("loop ended (%v) before the target failed", err)
		case <-ctx.Done():
			t.Fatal("the target never failed")
		case <-time.After(5 * time.Millisecond):
		}
	}
	close(h.ex.release)
	if err := <-done; err != nil {
		t.Fatalf("loop: %v; want it to run the resumed target and return", err)
	}
	for _, id := range []int64{older.Event.ID, res.Event.ID} {
		if r, err := h.eng.Store.GetRun(ctx, runOf(id)); err != nil || r.State != store.RunSucceeded {
			t.Errorf("event %d run %+v, %v; want succeeded", id, r, err)
		}
	}
}

// A drain of one pipeline refuses a target event of another: it would never
// reach that event, and would dispatch the selected pipeline's older events
// for a waiter that is not waiting on them (#66).
func TestDrainRefusesATargetOfAnotherPipeline(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	h.add("name: other\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	if _, err := h.eng.Trigger(context.Background(), EventRequest{Pipeline: "other", Source: SourceCLI, Payload: strings.NewReader("x"), MaxBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "other", EventsThrough: res.Event.ID, UntilIdle: true})
	if err == nil || !strings.Contains(err.Error(), `belongs to pipeline "ev"`) {
		t.Fatalf("loop over %q with an event of %q: %v; want a mismatch refusal", "other", "ev", err)
	}
	runs, err := h.eng.Store.ListRuns(ctx, "other", 0)
	if err != nil || len(runs) != 0 {
		t.Fatalf("other's runs = %d, %v; the refused drain must dispatch nothing", len(runs), err)
	}
}

// A queued target that the run cap is not holding back (here the pipeline
// was disabled, with a slot free) gives the waiter no reason to start other
// work (#55 review).
func TestWaitingStartsNothingWhenTheCapIsNotTheBlocker(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nmax_running: 2\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	manual := h.start("ev")
	res, err := h.trigger("", "x")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.eng.SetEnabled(context.Background(), "ev", false); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, Pipeline: "ev", EventsThrough: res.Event.ID, Done: h.eventSettled(res.Event.ID)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("loop: %v; want it still waiting at the deadline", err)
	}
	if n := h.ex.callCount("a"); n != 0 {
		t.Errorf("%d stage executions; want none: the manual run cannot unblock the event", n)
	}
	if r, err := h.eng.Store.GetRun(context.Background(), manual); err != nil || r.State != store.RunRunning {
		t.Errorf("manual run %+v, %v; want it untouched", r, err)
	}
}

// awaitStart waits for the next stage start, failing (rather than hanging)
// if the loop ends or ctx expires first.
func (h *harness) awaitStart(ctx context.Context, done <-chan error, what string) {
	h.t.Helper()
	select {
	case <-h.ex.started:
	case err := <-done:
		h.t.Fatalf("loop ended (%v) before %s started", err, what)
	case <-ctx.Done():
		h.t.Fatalf("%s never started", what)
	}
}

// eventSettled reports whether event id has a run that is no longer running.
func (h *harness) eventSettled(id int64) func(context.Context) bool {
	return func(ctx context.Context) bool {
		ev, err := h.eng.Store.GetEvent(ctx, id)
		if err != nil || ev.State != store.EventStarted {
			return false
		}
		r, err := h.eng.Store.GetRun(ctx, ev.RunID)
		return err == nil && r.State != store.RunRunning
	}
}

// With free slots, a schedule still never starts a second scheduled run, and
// a due schedule waiting on its running run does not hold events back; once
// it can fire, an older due schedule takes the next slot before newer events.
func TestMaxRunningKeepsSchedulesCoalescedBesideEventRuns(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nmax_running: 3\nschedule: {interval: 1h}\nevents: {max_queued: 10}\nstages:\n  - {id: a, cmd: x}\n", true)
	ctx := context.Background()
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	h.now = h.now.Add(2 * time.Hour)
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	byTrigger := func() map[string]int {
		t.Helper()
		running, scheduled, err := h.eng.Store.RunSlots(ctx, "ev")
		if err != nil {
			t.Fatal(err)
		}
		n := map[string]int{}
		if scheduled > 0 {
			n["schedule"] = scheduled
		}
		if running > scheduled {
			n["event"] = running - scheduled
		}
		return n
	}
	if n := byTrigger(); n["schedule"] != 1 || len(n) != 1 {
		t.Fatalf("running %v; want one scheduled run despite free slots", n)
	}
	for range 4 {
		if _, err := h.trigger("", "x"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.eng.startEvents(ctx, "", true, 0); err != nil {
		t.Fatal(err)
	}
	if n := byTrigger(); n["schedule"] != 1 || n["event"] != 2 {
		t.Fatalf("running %v; want the scheduled run plus two event runs", n)
	}
	st, err := h.eng.Status(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if ps := st.Pipelines[0]; ps.MaxRunning != 3 || len(ps.ActiveRunIDs) != 3 || ps.QueuedEvents != 2 || ps.ActiveRunID == nil || *ps.ActiveRunID != ps.ActiveRunIDs[0] {
		t.Fatalf("status %+v; want 3/3 running, 2 queued", ps)
	}
	sched, _ := h.eng.Store.ActiveRunIDs(ctx, "ev") // the scheduled run is the oldest
	if err := h.eng.Store.FinishRun(ctx, sched[0], store.RunSucceeded, "", "", nil, h.now); err != nil {
		t.Fatal(err)
	}
	// The schedule became due before the queued events arrived: it goes first.
	if _, err := h.eng.startEvents(ctx, "", true, 0); err != nil {
		t.Fatal(err)
	}
	if n := byTrigger(); n["event"] != 2 || n["schedule"] != 0 {
		t.Fatalf("running %v; events must yield the slot to the older due schedule", n)
	}
	if err := h.eng.schedule(ctx); err != nil {
		t.Fatal(err)
	}
	if n := byTrigger(); n["schedule"] != 1 || n["event"] != 2 {
		t.Fatalf("running %v; want the due schedule in the freed slot", n)
	}
}

// overlapExec turns limitedExec's overlap check on for shell stages without
// its concurrency limit, to prove the default max_running of 1 alone keeps
// event runs sequential.
type overlapExec struct{ inner *limitedExec }

func (o *overlapExec) Execute(ctx context.Context, job stage.Job) stage.Result {
	return o.inner.Execute(ctx, job)
}

// The payload reaches a real shell stage only as a file: shell
// metacharacters in it are delivered byte for byte and run nothing.
func TestPayloadWithShellMetacharactersIsDataNotCode(t *testing.T) {
	h := newHarness(t, nil)
	h.eng.Executors[spec.KindShell] = shellexec.Executor{}
	h.eng.BaseEnv = []string{"PATH=/usr/bin:/bin"}
	canary := filepath.Join(t.TempDir(), "pwned")
	payload := "Subject: $(touch " + canary + ") `touch " + canary + "` ; touch " + canary + " | && \n\x00'\"\\"
	h.add("name: ev\nevents: {max_queued: 3}\nstages:\n  - {id: copy, cmd: 'cp \"$STAGEHAND_EVENT_FILE\" \"$STAGEHAND_WORK/got\"; echo \"$STAGEHAND_TRIGGER $STAGEHAND_EVENT_ID\" > \"$STAGEHAND_WORK/meta\"'}\n  - {id: after, needs: [copy], cmd: 'false'}\n", true)
	if _, err := h.trigger("mail-1", payload); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if _, err := os.Stat(canary); err == nil {
		t.Fatal("payload content was executed")
	}
	runs, _ := h.eng.Runs(context.Background(), "ev", 1)
	got, err := os.ReadFile(filepath.Join(h.eng.RunDir(runs[0].ID), "work", "got"))
	if err != nil || !bytes.Equal(got, []byte(payload)) {
		t.Fatalf("payload not delivered byte-exact: %q, %v", got, err)
	}
	meta, _ := os.ReadFile(filepath.Join(h.eng.RunDir(runs[0].ID), "work", "meta"))
	if strings.TrimSpace(string(meta)) != "event mail-1" {
		t.Errorf("meta %q", meta)
	}
}

func TestRetentionDeletesOnSuccessAndKeepsParkedRuns(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"ok", "fail", "ok"}})
	h.add(eventPipeline, true)
	ok, _ := h.trigger("ok", "secret deck")
	bad, _ := h.trigger("bad", "another secret")
	h.drain()
	ctx := context.Background()

	okEv, _ := h.eng.Store.GetEvent(ctx, ok.Event.ID)
	okRun, _ := h.eng.Store.GetRun(ctx, okEv.RunID)
	if okRun.State != store.RunSucceeded || okRun.FilesDeletedAt == nil || okEv.PayloadDeletedAt == nil {
		t.Fatalf("succeeded run: state %s, files deleted %v, payload deleted %v", okRun.State, okRun.FilesDeletedAt, okEv.PayloadDeletedAt)
	}
	if _, err := os.Stat(okEv.PayloadPath); !os.IsNotExist(err) {
		t.Error("payload of a succeeded run still on disk")
	}
	if _, err := os.Stat(h.eng.RunDir(okRun.ID)); !os.IsNotExist(err) {
		t.Error("run directory of a succeeded run still on disk")
	}

	badEv, _ := h.eng.Store.GetEvent(ctx, bad.Event.ID)
	badRun, _ := h.eng.Store.GetRun(ctx, badEv.RunID)
	if badRun.State != store.RunFailed || badRun.FilesDeletedAt != nil {
		t.Fatalf("failed run: %s, files deleted %v", badRun.State, badRun.FilesDeletedAt)
	}
	if _, err := os.Stat(badEv.PayloadPath); err != nil {
		t.Fatal("payload of a parked run was deleted; it must survive for resume")
	}
	// Resume works and, once it succeeds, the payload goes.
	if _, err := h.eng.Resume(ctx, badRun.ID, ""); err != nil {
		t.Fatal(err)
	}
	h.runToEnd(badRun.ID)
	// Deleted at once when the run succeeds, not only by the periodic sweep.
	if _, err := os.Stat(badEv.PayloadPath); !os.IsNotExist(err) {
		t.Error("payload kept after the resumed run succeeded")
	}
}

func TestPurgedRunCannotResume(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail"}})
	h.add(eventPipeline, true)
	res, _ := h.trigger("p", "secret")
	h.drain()
	ctx := context.Background()
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if err := h.eng.Purge(ctx, ev.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ev.PayloadPath); !os.IsNotExist(err) {
		t.Error("purge left the payload")
	}
	if _, err := h.eng.Resume(ctx, ev.RunID, ""); err == nil {
		t.Error("resumed a run whose files were deleted")
	}
}

func TestEventsRefusedWhenNotOptedInOrDisabledOrTooLarge(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nstages:\n  - {id: a, cmd: x}\n", true)
	if _, err := h.trigger("", "x"); !errors.Is(err, ErrEventsDisabled) {
		t.Errorf("no events block: %v", err)
	}
	h.add(eventPipeline, false) // replacing keeps the pipeline enabled
	h.eng.SetEnabled(context.Background(), "ev", false)
	if _, err := h.trigger("", "x"); !errors.Is(err, ErrPipelineDisabled) {
		t.Errorf("disabled pipeline: %v", err)
	}
	h.eng.SetEnabled(context.Background(), "ev", true)
	_, err := h.eng.Trigger(context.Background(), EventRequest{Pipeline: "ev", Payload: strings.NewReader("12345"), MaxBytes: 4})
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Errorf("oversized: %v", err)
	}
	if _, err := h.trigger("bad key with spaces", "x"); !errors.Is(err, ErrBadEventKey) {
		t.Errorf("bad key: %v", err)
	}
	if files, _ := os.ReadDir(h.eng.payloadDir()); len(files) != 0 {
		t.Errorf("refused events left %d files", len(files))
	}
}

// Events and a schedule on one pipeline share the one-run-at-a-time rule.
func TestScheduleAndEventsCoexist(t *testing.T) {
	h := newHarness(t, nil)
	h.add("name: ev\nschedule: {interval: 1h}\nevents: {max_queued: 3}\nstages:\n  - {id: a, cmd: x}\n", true)
	if _, err := h.trigger("e1", "x"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Schedule: true, UntilIdle: true}); err != nil {
		t.Fatal(err)
	}
	runs, _ := h.eng.Runs(context.Background(), "ev", 10)
	triggers := map[string]int{}
	for _, r := range runs {
		triggers[r.Trigger]++
	}
	if triggers["schedule"] != 1 || triggers["event"] != 1 {
		t.Fatalf("runs by trigger %v; want one scheduled and one event run", triggers)
	}
}

func TestConcurrentDuplicateTriggersStoreOneEvent(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := h.trigger("same", "x"); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	evs, _ := h.eng.Store.ListEvents(context.Background(), "ev", "", 50)
	if len(evs) != 1 {
		t.Fatalf("%d events stored for one key", len(evs))
	}
	if files, _ := os.ReadDir(h.eng.payloadDir()); len(files) != 1 {
		t.Errorf("%d payload files for one event", len(files))
	}
}

// The payload goes the moment its run succeeds, not at the next periodic
// sweep (which runs only once a minute under serve).
func TestPayloadDeletedAtTheMomentTheRunSucceeds(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	res, err := h.trigger("now", "confidential")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := h.eng.startEvents(ctx, "", true, 0); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		busy, err := h.eng.advanceAll(ctx, advanceScope{launch: true})
		if err != nil {
			t.Fatal(err)
		}
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("run did not settle")
		}
		time.Sleep(10 * time.Millisecond)
	}
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if r, _ := h.eng.Store.GetRun(ctx, ev.RunID); r.State != store.RunSucceeded {
		t.Fatalf("run %s", r.State)
	}
	if _, err := os.Stat(ev.PayloadPath); !os.IsNotExist(err) {
		t.Fatal("payload still on disk right after the run succeeded")
	}
}

// An intake in another process may have placed its payload file and not yet
// committed the event. A sweep at that moment must leave the file alone.
func TestSweepSparesAPayloadWhoseIntakeHasNotCommitted(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	h.now = time.Now()
	ctx := context.Background()
	// The sweeping process (e.g. serve) has the store open already.
	other, err := store.Open(ctx, filepath.Join(h.eng.Home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	peer := New(other, h.eng.Home, nil, nil, nil)
	peer.Now = func() time.Time { return h.now }
	var swept bool
	registered, err := h.eng.Store.GetPipeline(ctx, "ev")
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = h.eng.Store.InsertEvent(ctx, store.Event{Pipeline: "ev", Key: "k", Source: SourceHTTP, ReceivedAt: h.now,
		PayloadPath: filepath.Join(h.eng.payloadDir(), "placed.payload")}, registered.CreatedAt, 3, func() error {
		os.MkdirAll(h.eng.payloadDir(), 0o700)
		if err := os.WriteFile(filepath.Join(h.eng.payloadDir(), "placed.payload"), []byte("deck"), 0o600); err != nil {
			return err
		}
		// The sweep runs in the other process while this intake's
		// transaction is still open.
		swept = true
		return peer.sweepOrphanPayloads(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if !swept {
		t.Fatal("sweep did not run")
	}
	if _, err := os.Stat(filepath.Join(h.eng.payloadDir(), "placed.payload")); err != nil {
		t.Fatal("sweep deleted the payload of an intake that was about to commit")
	}
}

// Purge claims the deletion in the database before touching files, so a
// concurrent resume is refused instead of resuming a run whose files vanish.
func TestPurgeAndResumeAreMutuallyExclusive(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail"}})
	h.add(eventPipeline, true)
	res, _ := h.trigger("p", "secret")
	h.drain()
	ctx := context.Background()
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	// A claim without the file removal, as if purge stopped right after it.
	if _, err := h.eng.Store.ClaimFilesDeletion(ctx, ev.RunID, h.now); err != nil {
		t.Fatal(err)
	}
	if _, err := h.eng.Resume(ctx, ev.RunID, ""); err == nil {
		t.Fatal("resume accepted a run already claimed for deletion")
	}
	// And the other order: once resumed (running), it cannot be claimed.
	h2 := newHarness(t, map[string][]string{"a": {"fail", "hang"}})
	h2.add(eventPipeline, true)
	res2, _ := h2.trigger("q", "secret")
	h2.drain()
	ev2, _ := h2.eng.Store.GetEvent(ctx, res2.Event.ID)
	if _, err := h2.eng.Resume(ctx, ev2.RunID, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := h2.eng.Store.ClaimFilesDeletion(ctx, ev2.RunID, h2.now); !errors.Is(err, store.ErrNotDeletable) {
		t.Fatalf("claimed a running run: %v", err)
	}
	if err := h2.eng.Purge(ctx, ev2.RunID); err == nil {
		t.Fatal("purged a running run")
	}
	if _, err := os.Stat(ev2.PayloadPath); err != nil {
		t.Fatal("payload of the resumed run is gone")
	}
}

// A deletion interrupted after its claim is finished by the next sweep.
func TestInterruptedDeletionIsFinished(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail"}})
	h.add(eventPipeline, true)
	res, _ := h.trigger("p", "secret")
	h.drain()
	ctx := context.Background()
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if _, err := h.eng.Store.ClaimFilesDeletion(ctx, ev.RunID, h.now); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ev.PayloadPath); err != nil {
		t.Fatal("setup: payload should still be on disk")
	}
	if err := h.eng.applyRetention(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ev.PayloadPath); !os.IsNotExist(err) {
		t.Error("claimed payload not removed by the sweep")
	}
	if _, err := os.Stat(h.eng.RunDir(ev.RunID)); !os.IsNotExist(err) {
		t.Error("claimed run directory not removed by the sweep")
	}
}

// Drop commits "dropped" before unlinking: if the unlink never happens the
// event is still not runnable, and the sweep removes the file later.
func TestDroppedEventNeverRunsEvenIfItsFileSurvives(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	h.eng.SetEnabled(context.Background(), "ev", false)
	h.eng.SetEnabled(context.Background(), "ev", true)
	res, _ := h.trigger("d", "secret")
	ctx := context.Background()
	// Make the unlink fail: replace the payload with a non-empty directory.
	os.Remove(res.Event.PayloadPath)
	os.MkdirAll(filepath.Join(res.Event.PayloadPath, "x"), 0o700)
	_, err := h.eng.DropEvent(ctx, res.Event.ID)
	if err == nil {
		t.Fatal("setup: unlink should have failed")
	}
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if ev.State != store.EventDropped || ev.PayloadDeletedAt == nil {
		t.Fatalf("event %s after a failed unlink; it must already be dropped", ev.State)
	}
	h.drain()
	if h.ex.callCount("a") != 0 {
		t.Fatal("a dropped event ran")
	}
}

// An event that never started outlives its pipeline. Registering the name again
// used to start it, two days late and with the new spec.
func TestARemovedPipelinesWaitingEventNeverStartsUnderANewOne(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	ctx := context.Background()
	h.trigger("started", "x")
	h.drain()
	old, _ := h.trigger("waits", "secret")
	if err := h.eng.RemovePipeline(ctx, "ev"); err != nil {
		t.Fatal(err)
	}
	for _, replace := range []bool{false, true} {
		_, err := h.eng.AddPipeline(ctx, []byte(eventPipeline), "/src", replace, true)
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("event %d ", old.Event.ID)) {
			t.Fatalf("add with replace=%v while an old event waits: %v", replace, err)
		}
	}
	if ev, _ := h.eng.Store.GetEvent(ctx, old.Event.ID); ev.State != store.EventQueued {
		t.Fatalf("the refused add changed the event to %s", ev.State)
	}
	if _, err := h.eng.DropEvent(ctx, old.Event.ID); err != nil {
		t.Fatal(err)
	}
	h.add(eventPipeline, true)
	h.drain()
	if n := h.ex.callCount("a"); n != 1 {
		t.Fatalf("stage ran %d times, want only the event from before the removal", n)
	}
	h.trigger("new", "y")
	h.add(eventPipeline, true) // a waiting event of the registered pipeline itself is no obstacle to an update
}

// swapReader runs do when the payload has been read to its end.
type swapReader struct {
	io.Reader
	do func()
}

func (r *swapReader) Read(b []byte) (int, error) {
	n, err := r.Reader.Read(b)
	if err == io.EOF && r.do != nil {
		r.do()
		r.do = nil
	}
	return n, err
}

// The pipeline is removed, or removed and registered again, while a slow
// payload is still being read. The event belongs to the old registration.
func TestAnEventIsNotStoredForAnotherRegistrationThanItCameFor(t *testing.T) {
	for _, again := range []bool{false, true} {
		h := newHarness(t, nil)
		h.add(eventPipeline, true)
		ctx := context.Background()
		_, err := h.eng.Trigger(ctx, EventRequest{Pipeline: "ev", Key: "slow", Source: SourceCLI, MaxBytes: 1 << 20, Payload: &swapReader{strings.NewReader("x"), func() {
			if err := h.eng.RemovePipeline(ctx, "ev"); err != nil {
				t.Error(err)
			}
			h.now = h.now.Add(time.Second)
			if again {
				h.add(eventPipeline, true)
			}
		}}})
		if !errors.Is(err, store.ErrStale) {
			t.Fatalf("registered again %v: %v, want ErrStale", again, err)
		}
		if evs, _ := h.eng.Store.ListEvents(ctx, "", "", 5); len(evs) != 0 {
			t.Fatalf("registered again %v: stored %+v", again, evs)
		}
		if files, _ := os.ReadDir(h.eng.payloadDir()); len(files) != 0 {
			t.Fatalf("registered again %v: %d payload files left", again, len(files))
		}
	}
	// An update keeps the registration: the event is accepted.
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	res, err := h.eng.Trigger(context.Background(), EventRequest{Pipeline: "ev", Key: "slow", Source: SourceCLI, MaxBytes: 1 << 20, Payload: &swapReader{strings.NewReader("x"), func() {
		h.now = h.now.Add(time.Second)
		h.add(eventPipeline, true)
	}}})
	if err != nil || res.Event.ID == 0 {
		t.Fatalf("event during an update: %+v, %v", res, err)
	}
}

// The reviewer's scenario: a payload whose bytes were written long ago (a
// slow producer that waited before closing) is placed just before a sweep in
// another process, while its event has not committed. Its age must not make
// it an orphan.
func TestSweepSparesAnAgedPayloadWhoseIntakeHasNotCommitted(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	h.now = time.Now()
	ctx := context.Background()
	other, err := store.Open(ctx, filepath.Join(h.eng.Home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	peer := New(other, h.eng.Home, nil, nil, nil)
	peer.Now = func() time.Time { return h.now }
	var placed string
	h.eng.beforeEventCommit = func(path string) {
		placed = path
		old := h.now.Add(-2 * time.Hour)
		os.Chtimes(path, old, old)
		if err := peer.sweepOrphanPayloads(ctx); err != nil {
			t.Error(err)
		}
	}
	res, err := h.trigger("aged", "deck bytes")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(placed); err != nil {
		t.Fatalf("an aged payload of an uncommitted intake was swept: %v", err)
	}
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if ev.State != store.EventQueued || ev.PayloadDeletedAt != nil {
		t.Fatalf("event %+v", ev)
	}
	// Once committed and unlocked, a genuinely unreferenced old file goes.
	stray := filepath.Join(h.eng.payloadDir(), "stray.payload")
	os.WriteFile(stray, []byte("x"), 0o600)
	old := h.now.Add(-2 * time.Hour)
	os.Chtimes(stray, old, old)
	if err := peer.sweepOrphanPayloads(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Error("an unreferenced, unlocked old file was not swept")
	}
	if _, err := os.Stat(placed); err != nil {
		t.Error("the committed event's payload was swept")
	}
}

// Retrying purge after an interrupted deletion finishes it, instead of
// reporting success while the confidential files stay.
func TestPurgeRetryFinishesAnInterruptedDeletion(t *testing.T) {
	h := newHarness(t, map[string][]string{"a": {"fail"}})
	h.add(eventPipeline, true)
	res, _ := h.trigger("p", "secret")
	h.drain()
	ctx := context.Background()
	ev, _ := h.eng.Store.GetEvent(ctx, res.Event.ID)
	if _, err := h.eng.Store.ClaimFilesDeletion(ctx, ev.RunID, h.now); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Purge(ctx, ev.RunID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ev.PayloadPath); !os.IsNotExist(err) {
		t.Error("purge retry left the payload")
	}
	if _, err := os.Stat(h.eng.RunDir(ev.RunID)); !os.IsNotExist(err) {
		t.Error("purge retry left the run directory")
	}
}

// A schedule that is due again every time its run ends must not starve
// queued events: whichever is older gets the slot.
func TestDueScheduleDoesNotStarveQueuedEvents(t *testing.T) {
	h := newHarness(t, nil)
	// Frozen clock: the 1-minute schedule is due on every pass.
	h.add("name: ev\nschedule: {interval: 1m}\nevents: {max_queued: 3}\nstages:\n  - {id: a, cmd: x}\n", true)
	ctx := context.Background()
	// The schedule has been due since before the event arrived; it goes
	// first, then the event, even though the schedule is due again.
	h.now = h.now.Add(30 * time.Second)
	if _, err := h.trigger("e1", "x"); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := h.eng.schedule(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := h.eng.startEvents(ctx, "", true, 0); err != nil {
			t.Fatal(err)
		}
		runs, _ := h.eng.Runs(ctx, "ev", 10)
		h.eng.Store.FinishRun(ctx, runs[0].ID, store.RunSucceeded, "", "", nil, h.now)
		h.now = h.now.Add(2 * time.Minute) // longer than the interval
	}
	evs, _ := h.eng.Store.ListEvents(ctx, "ev", store.EventQueued, 10)
	if len(evs) != 0 {
		t.Fatalf("event starved: %d still queued after 4 slots", len(evs))
	}
	runs, _ := h.eng.Runs(ctx, "ev", 10)
	if runs[len(runs)-1].Trigger != "schedule" || runs[len(runs)-2].Trigger != "event" {
		t.Errorf("order %v; want the older schedule first, then the event", triggers(runs))
	}
}

func triggers(rs []RunSummary) []string {
	var out []string
	for i := len(rs) - 1; i >= 0; i-- {
		out = append(out, rs[i].Trigger)
	}
	return out
}

// The sweep must take its exclusive lock on a writable descriptor (NFS
// emulates flock with fcntl locks, which need one) and must not mistake a
// permanent locking error for an intake in progress.
func TestSweepOpensCandidatesWritable(t *testing.T) {
	h := newHarness(t, nil)
	os.MkdirAll(h.eng.payloadDir(), 0o700)
	ro := filepath.Join(h.eng.payloadDir(), "readonly.payload")
	os.WriteFile(ro, []byte("x"), 0o400)
	old := h.now.Add(-time.Hour)
	os.Chtimes(ro, old, old)
	err := h.eng.sweepOrphanPayloads(context.Background())
	if os.Geteuid() == 0 {
		// root can open a 0400 file read-write; the file is swept.
		if err != nil {
			t.Fatal(err)
		}
		if _, serr := os.Stat(ro); !os.IsNotExist(serr) {
			t.Error("unreferenced old file not swept")
		}
		return
	}
	if err == nil {
		t.Fatal("a file the sweep cannot open writable was silently treated as in use")
	}
}

// An events-only loop (trigger --wait without serve) cannot dispatch
// schedules, so it must not yield an event to a due schedule.
func TestEventsOnlyLoopDoesNotWaitForASchedule(t *testing.T) {
	h := newHarness(t, nil)
	// Enabled with a schedule: due at once (first_due = now).
	h.add("name: ev\nschedule: {interval: 1h}\nevents: {max_queued: 3}\nstages:\n  - {id: a, cmd: x}\n", true)
	h.now = h.now.Add(time.Minute) // the event is newer than the due time
	res, err := h.trigger("e", "x")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, UntilIdle: true}); err != nil {
		t.Fatal(err)
	}
	ev, _ := h.eng.Store.GetEvent(context.Background(), res.Event.ID)
	if ev.State != store.EventStarted {
		t.Fatalf("event %s; an events-only loop stalled behind a schedule it cannot run", ev.State)
	}
}

// A loop whose goal is already met dispatches nothing.
func TestLoopWithDoneAlreadyTrueStartsNothing(t *testing.T) {
	h := newHarness(t, nil)
	h.add(eventPipeline, true)
	if _, err := h.trigger("newer", "x"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := h.eng.Loop(ctx, LoopOptions{Events: true, UntilIdle: true, Done: func(context.Context) bool { return true }}); err != nil {
		t.Fatal(err)
	}
	if n := h.ex.callCount("a"); n != 0 {
		t.Fatalf("started %d attempts although the caller's goal was already met", n)
	}
}
