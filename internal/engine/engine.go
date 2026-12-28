// Package engine drives pipelines: it registers specs, creates runs, starts
// ready stages, folds their results, parks runs on a blocked or failed stage,
// resumes and cancels them, and fires schedules.
//
// Only the process that holds the home lock calls Recover and Loop. Other
// processes may call AddPipeline, SetEnabled, StartRun, Resume and Cancel:
// those only write rows, and the lock holder picks them up.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
	"github.com/gitmoot/stagehand/internal/store"
)

// DefaultPoll is how often the loop re-reads the store when nothing wakes it.
const DefaultPoll = 5 * time.Second

// DefaultUsageLimitWait is the longest provider usage limit a stage waits
// out (once) instead of skipping its run.
const DefaultUsageLimitWait = 2 * time.Minute

// DefaultDeferLimit is how long a stage keeps trying again while its
// execution backend refuses to start it for now (sandboxd draining or full)
// before it fails, when the backend sets no limit of its own.
const DefaultDeferLimit = time.Hour

// deferGap is how much later than its requested time a deferred stage may
// try again with its refusals still counted as one unbroken streak. A longer
// gap (the runner was down, or no slot was free) starts a new streak, so
// only time spent trying counts toward DeferLimit (#91).
const deferGap = 5 * time.Minute

var (
	errCancelled = errors.New("cancelled by operator")
	errStopping  = errors.New("interrupted: the runner stopped while this stage ran")
)

// Engine runs pipelines against a store.
type Engine struct {
	Store *store.Store
	// Home is the state directory; run files live in Home/runs/<id>.
	Home string
	// Executors run stages by kind.
	Executors map[spec.Kind]stage.Executor
	// BaseEnv is given to every shell stage (KEY=VALUE), before STAGEHAND_*
	// and the stage's env_keys. Keep it to non-secret basics such as PATH.
	BaseEnv []string
	// Now and Jitter are replaceable for tests.
	Now    func() time.Time
	Jitter func(max time.Duration) time.Duration
	Log    *slog.Logger
	Poll   time.Duration
	// UsageLimitWait is the longest usage limit a stage waits out before
	// retrying once; a longer one skips the run. Zero means
	// DefaultUsageLimitWait.
	UsageLimitWait time.Duration
	// DeferLimit is how long a stage's attempts may keep being deferred
	// (the backend started nothing) before the stage fails. Zero means
	// DefaultDeferLimit. The sandboxd backend sets it from its VM lifetime
	// (agentexec.Sandboxd.DeferLimit).
	DeferLimit time.Duration

	mu       sync.Mutex
	inflight map[flightKey]flight
	// liveResources are tracked by attempts still running in this process;
	// the cleanup sweep leaves them alone.
	liveResources map[string]bool
	// running counts attempts in flight per stage kind, for executors with
	// a concurrency limit (stage.Limiter).
	running map[spec.Kind]int
	// stopping is set once Loop is shutting down; advance then only folds
	// results and never starts a stage.
	stopping atomic.Bool
	// nextDue is the earliest time a pending stage waits for (a usage limit
	// or a deferred retry) seen by the latest advance pass; Loop wakes then
	// rather than at its next poll (#94). Guarded by mu.
	nextDue time.Time
	// afterFinishAttempt, if set (tests only), runs after an attempt's
	// result is recorded and before its in-flight entry is removed.
	afterFinishAttempt func(run int64, stage string, attempt int)
	// beforeEventCommit, if set (tests only), runs after an intake has
	// placed its payload file and before its event commits.
	beforeEventCommit func(payloadPath string)
	wake              chan struct{}
	wg                sync.WaitGroup
}

type flightKey struct {
	run   int64
	stage string
}

// flight is the attempt currently running for a flightKey. A retry can start
// while the previous attempt's goroutine is still tearing down, so teardown
// removes the entry only if it is still its own attempt's.
type flight struct {
	attempt int
	cancel  context.CancelCauseFunc
}

// New returns an engine with defaults filled in.
func New(st *store.Store, home string, executors map[spec.Kind]stage.Executor, baseEnv []string, log *slog.Logger) *Engine {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Engine{
		Store:         st,
		Home:          home,
		Executors:     executors,
		BaseEnv:       baseEnv,
		Now:           time.Now,
		Jitter:        defaultJitter,
		Log:           log,
		Poll:          DefaultPoll,
		inflight:      map[flightKey]flight{},
		liveResources: map[string]bool{},
		running:       map[spec.Kind]int{},
		wake:          make(chan struct{}, 1),
	}
}

func defaultJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return rand.N(max)
}

func (e *Engine) now() time.Time { return e.Now().UTC() }

func (e *Engine) usageLimitWait() time.Duration {
	if e.UsageLimitWait > 0 {
		return e.UsageLimitWait
	}
	return DefaultUsageLimitWait
}

func (e *Engine) deferLimit() time.Duration {
	if e.DeferLimit > 0 {
		return e.DeferLimit
	}
	return DefaultDeferLimit
}

func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// RunDir is the directory holding a run's work, logs and result files.
func (e *Engine) RunDir(runID int64) string {
	return filepath.Join(e.Home, "runs", fmt.Sprint(runID))
}

// ---- pipelines ----

// AddPipeline validates and registers a spec. With replace it overwrites an
// existing pipeline of the same name (runs already created keep their
// snapshot). With enable it also enables the pipeline. A new name is refused
// while events of an earlier pipeline of that name wait: they would start.
func (e *Engine) AddPipeline(ctx context.Context, raw []byte, sourceDir string, replace, enable bool) (store.Pipeline, error) {
	sp, err := spec.Load(raw)
	if err != nil {
		return store.Pipeline{}, err
	}
	if sp.User != "" {
		if _, err := lookupAccount(sp.User); err != nil {
			return store.Pipeline{}, err
		}
	}
	now := e.now()
	existing, err := e.Store.GetPipeline(ctx, sp.Name)
	switch {
	case errors.Is(err, store.ErrNotFound):
		waiting, err := e.Store.QueuedEventCount(ctx, sp.Name)
		if err != nil {
			return store.Pipeline{}, err
		}
		if waiting > 0 {
			return store.Pipeline{}, fmt.Errorf("queued events of an earlier pipeline %q still wait (%d) and would start under this one; discard each with drop-event (events --pipeline %s --state queued --limit %d lists them)", sp.Name, waiting, sp.Name, waiting)
		}
		p := store.Pipeline{Name: sp.Name, SpecYAML: raw, SpecHash: spec.Hash(raw), SourceDir: sourceDir, CreatedAt: now, UpdatedAt: now, MaxRunning: sp.RunLimit(), MaxRunsPerDay: sp.DayLimit()}
		if enable {
			p.Enabled = true
			p.NextDueAt = firstDue(sp.Schedule, now, e.Jitter)
		}
		return p, e.Store.InsertPipeline(ctx, p)
	case err != nil:
		return store.Pipeline{}, err
	case !replace:
		return store.Pipeline{}, fmt.Errorf("pipeline %q %w (use --replace to update it)", sp.Name, store.ErrExists)
	}
	old, _ := spec.Load(existing.SpecYAML)
	p := existing
	p.SpecYAML, p.SpecHash, p.SourceDir, p.UpdatedAt, p.MaxRunning, p.MaxRunsPerDay = raw, spec.Hash(raw), sourceDir, now, sp.RunLimit(), sp.DayLimit()
	if enable && !p.Enabled {
		p.Enabled = true
		p.NextDueAt = firstDue(sp.Schedule, now, e.Jitter)
	} else if p.Enabled && !sameSchedule(old.Schedule, sp.Schedule) {
		p.NextDueAt = rescheduled(sp.Schedule, now, e.Jitter)
	}
	return p, e.Store.UpdatePipeline(ctx, p)
}

// SetEnabled turns a pipeline's schedule and event intake on or off; a
// disabled pipeline refuses new events and leaves queued ones waiting until
// it is enabled again. Enabling a schedule
// without `at` makes it due at once; with `at` it is due at the next slot.
func (e *Engine) SetEnabled(ctx context.Context, name string, enabled bool) (store.Pipeline, error) {
	p, err := e.Store.GetPipeline(ctx, name)
	if err != nil {
		return p, err
	}
	sp, err := spec.Load(p.SpecYAML)
	if err != nil {
		return p, err
	}
	if p.Enabled == enabled {
		return p, nil
	}
	p.Enabled = enabled
	p.UpdatedAt = e.now()
	p.NextDueAt = nil
	if enabled {
		p.NextDueAt = firstDue(sp.Schedule, p.UpdatedAt, e.Jitter)
	}
	return p, e.Store.UpdatePipeline(ctx, p)
}

// RemovePipeline deletes a pipeline that has no running run. Its runs stay.
func (e *Engine) RemovePipeline(ctx context.Context, name string) error {
	active, err := e.Store.HasActiveRun(ctx, name)
	if err != nil {
		return err
	}
	if active {
		return fmt.Errorf("pipeline %q has a running run; cancel it first", name)
	}
	return e.Store.DeletePipeline(ctx, name)
}

// ---- runs ----

// StartRun creates a run of the pipeline's current spec. It does not execute
// anything; the lock holder's Loop does.
func (e *Engine) StartRun(ctx context.Context, name, trigger string) (int64, error) {
	p, err := e.Store.GetPipeline(ctx, name)
	if err != nil {
		return 0, err
	}
	sp, err := spec.Load(p.SpecYAML)
	if err != nil {
		return 0, fmt.Errorf("stored spec for %q: %w", name, err)
	}
	return e.createRun(ctx, p, sp, trigger)
}

func (e *Engine) newRun(p store.Pipeline) store.Run {
	return store.Run{Pipeline: p.Name, SpecYAML: p.SpecYAML, SpecHash: p.SpecHash, SourceDir: p.SourceDir, CreatedAt: e.now()}
}

// createRun creates a non-scheduled run of p.
func (e *Engine) createRun(ctx context.Context, p store.Pipeline, sp spec.Spec, trigger string) (int64, error) {
	r := e.newRun(p)
	r.Trigger = trigger
	id, err := e.Store.CreateRun(ctx, r, stageIDs(sp))
	return e.created(p, id, trigger, err)
}

// scheduleRun creates a scheduled run of p that consumes slot in the same
// transaction.
func (e *Engine) scheduleRun(ctx context.Context, p store.Pipeline, sp spec.Spec, slot store.DueSlot) (int64, error) {
	id, err := e.Store.CreateScheduledRun(ctx, e.newRun(p), stageIDs(sp), slot)
	return e.created(p, id, store.TriggerSchedule, err)
}

func (e *Engine) created(p store.Pipeline, id int64, trigger string, err error) (int64, error) {
	if err == nil {
		e.Log.Info("run created", "pipeline", p.Name, "run", id, "trigger", trigger)
		e.signal()
	}
	return id, err
}

// skipRun records a scheduled run that a usage limit lasting until until
// skips before any of its stages starts, and consumes its slot, at once.
func (e *Engine) skipRun(ctx context.Context, p store.Pipeline, sp spec.Spec, until time.Time, slot store.DueSlot) (int64, error) {
	id, err := e.Store.CreateSkippedRun(ctx, e.newRun(p), stageIDs(sp), until, slot)
	if err == nil {
		e.Log.Info("run skipped", "pipeline", p.Name, "run", id, "trigger", store.TriggerSchedule, "reason", store.UsageLimitReason(until))
	}
	return id, err
}

func stageIDs(sp spec.Spec) []string {
	ids := make([]string, len(sp.Stages))
	for i, st := range sp.Stages {
		ids[i] = st.ID
	}
	return ids
}

// Resume re-runs a parked run from a stage: that stage, everything that
// depends on it, and every stage that has not succeeded go back to pending.
// from defaults to the stage the run halted on.
func (e *Engine) Resume(ctx context.Context, runID int64, from string) (pipeline string, err error) {
	run, err := e.Store.GetRun(ctx, runID)
	if err != nil {
		return "", err
	}
	sp, err := spec.Load(run.SpecYAML)
	if err != nil {
		return "", fmt.Errorf("run %d spec snapshot: %w", runID, err)
	}
	if run.State == store.RunSkipped {
		// Refused before --from is needed: a slot skipped before it started
		// has no halted stage. ResumeRun refuses it too.
		return "", fmt.Errorf("run %d: %w", runID, store.ErrSkippedRun)
	}
	explicit := from != ""
	if !explicit {
		from = run.HaltStage
	}
	if from == "" {
		return "", fmt.Errorf("run %d has no halted stage; pass --from <stage>", runID)
	}
	if _, ok := sp.Stage(from); !ok {
		return "", fmt.Errorf("run %d has no stage %q", runID, from)
	}
	stages, err := e.Store.ListStages(ctx, runID)
	if err != nil {
		return "", err
	}
	attempts, err := e.Store.ListAttempts(ctx, runID)
	if err != nil {
		return "", err
	}
	reset := map[string]bool{}
	rewound := map[string]bool{}
	for _, id := range sp.Dependents(from) {
		reset[id] = true
		rewound[id] = id != from
	}
	// A stage the run continued past (on_fail: continue) is settled: the
	// stages after it already ran without it, so only --from it or a stage
	// before it reruns it.
	latest := latestAttempts(attempts)
	passed := continuedPast(sp, stages, latest)
	for _, st := range stages {
		if st.State != store.StageSucceeded && !passed[st.StageID] {
			reset[st.StageID] = true
		}
	}
	// A stage --from names runs even if an upstream stage said it is not
	// needed (#70), and keeps that override until it succeeds: a plain
	// resume never drops it. An explicit --from upstream of it clears the
	// override. That does not decide again whether it is needed: the
	// retained decision applies until the stage that made it reruns.
	var resets []store.StageReset
	var ids []string
	for i := range stages {
		st := &stages[i]
		if !reset[st.StageID] {
			continue
		}
		st.State = store.StagePending
		st.Forced = explicit && st.StageID == from || st.Forced && !(explicit && rewound[st.StageID])
		ids = append(ids, st.StageID)
		resets = append(resets, store.StageReset{StageID: st.StageID, Forced: st.Forced})
	}
	// A stage out of attempts can only be skipped again, by a decision that
	// this resume retains. ResumeRun refuses if the run has moved on since it
	// was read above, so the attempts counted here are all there are.
	waived, _ := waivers(sp, stages, latest)
	for i := range stages {
		st := &stages[i]
		stg, _ := sp.Stage(st.StageID)
		if _, skipped := waived[st.StageID]; reset[st.StageID] && !(skipped && waivable(st)) && attemptsSpent(stg, *st, attempts) {
			return "", fmt.Errorf("run %d cannot be resumed from %s: stage %q would run again, and its max_attempts %d is reached; start a new run", runID, from, st.StageID, stg.AttemptLimit())
		}
	}
	if err := e.Store.ResumeRun(ctx, runID, run.FinishedAt, resets, e.now()); err != nil {
		return "", err
	}
	e.Log.Info("run resumed", "run", runID, "from", from, "stages", ids)
	e.signal()
	return run.Pipeline, nil
}

// Cancel asks for a running run to stop. The lock holder kills its running
// stages and marks the run cancelled.
func (e *Engine) Cancel(ctx context.Context, runID int64) error {
	if err := e.Store.RequestCancel(ctx, runID); err != nil {
		return err
	}
	e.signal()
	return nil
}

// ---- execution (lock holder only) ----

// CleanupInterval is how often Loop retries pending cleanups.
const CleanupInterval = time.Minute

// Recover makes sure the database is still this binary's, then finishes
// attempts a previous process left running: they become
// interrupted (the next advance parks their run). It then sweeps pending
// cleanups, stopping whatever earlier attempts started (process groups,
// sandboxes). Call it once after taking the lock, before Loop.
func (e *Engine) Recover(ctx context.Context) error {
	if err := e.Store.CheckSchema(ctx); err != nil {
		return err
	}
	attempts, err := e.Store.RunningAttempts(ctx)
	if err != nil {
		return err
	}
	for _, a := range attempts {
		now := e.now()
		a.State = store.AttemptInterrupted
		a.Summary = "interrupted: the runner stopped while this stage ran"
		a.FinishedAt = &now
		if err := e.Store.FinishAttempt(ctx, a); err != nil {
			return err
		}
		e.Log.Warn("recovered interrupted attempt", "run", a.RunID, "stage", a.StageID, "attempt", a.Attempt)
	}
	return e.SweepCleanups(ctx)
}

// SweepCleanups offers every pending cleanup that no running attempt owns to
// every Cleaner, and forgets the ones confirmed gone. Failures stay pending
// and are retried on the next sweep.
func (e *Engine) SweepCleanups(ctx context.Context) error {
	pending, err := e.Store.PendingCleanups(ctx)
	if err != nil {
		return err
	}
	for _, p := range pending {
		e.mu.Lock()
		owned := e.liveResources[p.Resource]
		e.mu.Unlock()
		if owned {
			continue
		}
		done := false
		var errs []error
		for kind, ex := range e.Executors {
			c, ok := ex.(stage.Cleaner)
			if !ok {
				continue
			}
			d, err := c.Cleanup(ctx, p.Resource)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", kind, err))
			}
			done = done || d
		}
		switch {
		case done:
			if err := e.Store.ReleaseResource(ctx, p.Resource); err != nil {
				return err
			}
			e.Log.Info("cleaned up", "resource", p.Resource, "run", p.RunID, "stage", p.StageID)
		case len(errs) > 0:
			msg := errors.Join(errs...).Error()
			e.Log.Error("cleanup failed; will retry", "resource", p.Resource, "run", p.RunID, "stage", p.StageID, "tries", p.Tries+1, "err", msg)
			if err := e.Store.NoteCleanupFailure(ctx, p.Resource, msg); err != nil {
				return err
			}
		}
	}
	return nil
}

// LoopOptions selects what Loop does.
type LoopOptions struct {
	// Schedule fires due schedules.
	Schedule bool
	// Only, when non-nil, limits execution to these runs.
	Only map[int64]bool
	// Events starts runs for queued events (implied by Schedule).
	Events bool
	// Pipeline, when set, limits event starts and advancing to this one
	// pipeline.
	Pipeline string
	// EventsThrough, when non-zero, drains Pipeline's events in order
	// through that id and no further (it needs Pipeline and Events, and
	// excludes Schedule and Only). Each pass first settles what needs no
	// launch (cancels, finished attempts, runs that can no longer
	// progress), then starts events up to the id, then launches stages only
	// for the runs this drain owns (see drain): those it admitted, each
	// until that execution settles, and the target's run (even if resumed,
	// since that is what the caller waits for). While none is
	// running, the target is still queued and the run cap is what holds it
	// back, the pipeline's oldest running run (the next slot to free) may
	// launch instead. Other runs, including a resume of an older event, are
	// only folded, so their started stages still fold and honour cancels.
	// Done is honoured only once no owned run is running: a caller waiting
	// for one event neither takes on newer work nor strands older events
	// it admitted.
	EventsThrough int64
	// Done, when set, ends the loop as soon as it reports true after an
	// advance pass with nothing of the selected work in flight.
	Done func(context.Context) bool
	// Yield, when set, hands the work over as soon as it reports true: Loop
	// starts nothing more, waits for the stages it has running, and returns
	// with its runs still running, for the next executor to continue.
	Yield func() bool
	// UntilIdle returns once no selected run is running (and, with Events,
	// no enabled pipeline has a queued event left that may start today).
	UntilIdle bool
}

// Loop advances runs until ctx is done (or, with UntilIdle, until the
// selected runs have settled). It retries pending cleanups every
// CleanupInterval. When ctx ends, running stages are stopped and their runs
// parked as interrupted.
func (e *Engine) Loop(ctx context.Context, opts LoopOptions) error {
	var d *drain
	if opts.EventsThrough != 0 {
		if opts.Pipeline == "" || !opts.Events || opts.Schedule || opts.Only != nil {
			return errors.New("loop: EventsThrough needs Pipeline and Events, and excludes Schedule and Only")
		}
		// The drain dispatches Pipeline's events up to EventsThrough, so the
		// target must be one of them: another pipeline's event would never be
		// reached, and older events of the wrong pipeline would dispatch.
		ev, err := e.Store.GetEvent(ctx, opts.EventsThrough)
		if err != nil {
			return fmt.Errorf("loop: EventsThrough: %w", err)
		}
		if ev.Pipeline != opts.Pipeline {
			return fmt.Errorf("loop: event %d belongs to pipeline %q, not %q", ev.ID, ev.Pipeline, opts.Pipeline)
		}
		d = newDrain(opts.EventsThrough, opts.Pipeline)
	}
	poll := e.Poll
	if poll <= 0 {
		poll = DefaultPoll
	}
	lastSweep := e.now()
	sweep := func(ctx context.Context) {
		if serr := e.SweepCleanups(ctx); serr != nil && ctx.Err() == nil {
			e.Log.Error("cleanup sweep", "err", serr)
		}
		if rerr := e.applyRetention(ctx); rerr != nil && ctx.Err() == nil {
			e.Log.Error("retention", "err", rerr)
		}
		lastSweep = e.now()
	}
	// While Loop yields, a sweep runs beside it: a backend can be slow or
	// silent, and must not delay a cancel or the hand-over. swept is nil
	// without one; lastSweep belongs to the sweep until swept closes.
	var swept chan struct{}
	endSweep := func() {}
	defer func() { endSweep() }()
	for {
		// A caller's goal already met (e.g. its run settled while another
		// process held the lock) ends the loop before it dispatches work.
		if e.goalMet(ctx, opts, d) {
			e.foldFinished(ctx, opts, d)
			return nil
		}
		if opts.Yield != nil && opts.Yield() {
			e.foldFinished(ctx, opts, d)
			if e.inflightCount() == 0 {
				return nil
			}
			// The next executor cannot sweep before it has the lock.
			if swept == nil && e.now().Sub(lastSweep) >= CleanupInterval {
				sweepCtx, cancel := context.WithCancel(ctx)
				done := make(chan struct{})
				swept = done
				endSweep = func() {
					cancel()
					<-done
					swept = nil
				}
				go func() {
					defer close(done)
					sweep(sweepCtx)
				}()
			}
			select {
			case <-ctx.Done():
				e.stopAll(opts.Only)
				return ctx.Err()
			case <-swept:
				endSweep()
			case <-e.wake:
			case <-time.After(poll):
			}
			continue
		}
		endSweep()
		if d != nil {
			// Settle what needs no launch first (cancels, finished
			// attempts, runs that can no longer progress), so a slot that
			// frees on its own is used before any predecessor is launched.
			e.foldFinished(ctx, opts, d)
		}
		if opts.Schedule {
			if err := e.schedule(ctx); err != nil && ctx.Err() == nil {
				e.Log.Error("schedule", "err", err)
			}
		}
		if opts.Schedule || opts.Events {
			created, err := e.startEvents(ctx, opts.Pipeline, opts.Schedule, opts.EventsThrough)
			if err != nil && ctx.Err() == nil {
				e.Log.Error("start events", "err", err)
			}
			if d != nil {
				d.admit(created)
			}
		}
		scope := advanceScope{only: opts.Only, pipeline: opts.Pipeline, launch: true}
		var serr error
		if d != nil {
			// Every other run was folded above; launch only for these.
			if scope.only, serr = e.launchSet(ctx, d); serr != nil && ctx.Err() == nil {
				e.Log.Error("select runs to launch", "err", serr)
			}
			scope.settled = d.settled
		}
		busy, err := e.advanceAll(ctx, scope)
		if err != nil && ctx.Err() == nil {
			e.Log.Error("advance", "err", err)
		}
		// A pass whose selection failed has not shown the drain is done.
		busy = busy || serr != nil
		if !busy && (opts.Schedule || opts.Events) && opts.UntilIdle {
			// A run that just settled may leave events waiting behind it.
			if waiting, qerr := e.eventsWaiting(ctx, opts.Pipeline); qerr == nil && waiting {
				busy = true
			}
			// A schedule that yielded to an older event is still due.
			if due, serr := e.scheduleDue(ctx); opts.Schedule && serr == nil && due {
				busy = true
			}
		}
		if e.now().Sub(lastSweep) >= CleanupInterval || (opts.UntilIdle && !busy) {
			sweep(ctx)
		}
		if err == nil && e.goalMet(ctx, opts, d) {
			e.foldFinished(ctx, opts, d)
			return nil
		}
		if opts.UntilIdle && !busy && err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			e.stopAll(opts.Only)
			return ctx.Err()
		case <-e.wake:
		case <-time.After(e.sleepFor(poll)):
		}
	}
}

// noteDue records that a pending stage waits until t.
func (e *Engine) noteDue(t time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.nextDue.IsZero() || t.Before(e.nextDue) {
		e.nextDue = t
	}
}

// sleepFor is how long Loop sleeps before its next pass: until the earliest
// time a pending stage waits for, if that comes before poll, else poll. It
// clears that time; the next pass records it again while the stage waits.
func (e *Engine) sleepFor(poll time.Duration) time.Duration {
	e.mu.Lock()
	due := e.nextDue
	e.nextDue = time.Time{}
	e.mu.Unlock()
	if due.IsZero() {
		return poll
	}
	return max(min(due.Sub(e.now()), poll), 0)
}

// drain is what a standalone trigger --wait owns (LoopOptions.EventsThrough):
// the runs it admitted for events older than its target, each only until
// that execution settles, and the target's run. A run keeps its id when
// resumed and startEvents only ever returns new runs, so dropping an older
// run at settlement is enough to leave a later resume of it to the
// dispatcher. The target's run is the caller's awaited work, resumed or
// not, so it stays owned: the waiter reports how that run ends.
type drain struct {
	event    int64
	pipeline string
	owned    map[int64]bool
}

func newDrain(event int64, pipeline string) *drain {
	return &drain{event: event, pipeline: pipeline, owned: map[int64]bool{}}
}

func (d *drain) admit(ids []int64) {
	for _, id := range ids {
		d.owned[id] = true
	}
}

func (d *drain) settled(id int64) { delete(d.owned, id) }

// foldFinished advances the selected runs once without launching anything:
// finished attempts fold (e.g. a stage a cancel just stopped), cancels
// apply, and a run with nothing running and nothing left that can run
// settles. Loop calls it before returning on Done, and in EventsThrough
// mode at the start of each pass.
func (e *Engine) foldFinished(ctx context.Context, opts LoopOptions, d *drain) {
	scope := advanceScope{only: opts.Only, pipeline: opts.Pipeline}
	if d != nil {
		scope.settled = d.settled
	}
	if _, err := e.advanceAll(ctx, scope); err != nil && ctx.Err() == nil {
		e.Log.Error("final advance", "err", err)
	}
}

// stopAll interrupts every running stage, waits for them, and folds the
// results so their runs are parked rather than left running.
func (e *Engine) stopAll(only map[int64]bool) {
	e.stopping.Store(true)
	defer e.stopping.Store(false)
	e.mu.Lock()
	for _, f := range e.inflight {
		f.cancel(errStopping)
	}
	e.mu.Unlock()
	e.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := e.advanceAll(ctx, advanceScope{only: only}); err != nil {
		e.Log.Error("final advance", "err", err)
	}
}

// reserve takes an execution slot for a stage of kind, if its executor's
// limit allows one more. Every successful reserve is paired with unreserve.
func (e *Engine) reserve(kind spec.Kind) bool {
	limit := 0
	if l, ok := e.Executors[kind].(stage.Limiter); ok {
		limit = l.MaxConcurrent()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if limit > 0 && e.running[kind] >= limit {
		return false
	}
	e.running[kind]++
	return true
}

func (e *Engine) unreserve(kind spec.Kind) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running[kind]--
}

func (e *Engine) isInflight(k flightKey) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.inflight[k]
	return ok
}

func (e *Engine) inflightCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.inflight)
}

// goalMet reports whether the caller's Done holds with nothing in flight
// and, with a drain, no run the drain owns still running.
func (e *Engine) goalMet(ctx context.Context, opts LoopOptions, d *drain) bool {
	if opts.Done == nil || !opts.Done(ctx) || e.inflightCount() != 0 {
		return false
	}
	if d == nil {
		return true
	}
	starts, err := e.launchSet(ctx, d)
	return err == nil && len(starts) == 0
}

// launchSet is the set of running runs that may launch stages in this pass
// of drain d: the runs it owns and the target's run once it has one, or,
// when none is running, the target is still queued and the pipeline is
// enabled and at its run cap, the pipeline's oldest running run, whose end
// frees the next slot. On a lookup error the set is empty (launch nothing)
// and the error is returned.
func (e *Engine) launchSet(ctx context.Context, d *drain) (map[int64]bool, error) {
	starts := map[int64]bool{}
	ev, err := e.Store.GetEvent(ctx, d.event)
	if err != nil {
		return starts, err
	}
	var target int64
	if ev.State == store.EventStarted {
		target = ev.RunID
	}
	running, err := e.Store.ActiveRunIDs(ctx, d.pipeline) // oldest first
	if err != nil {
		return starts, err
	}
	for _, r := range running {
		if d.owned[r] || r == target {
			starts[r] = true
		}
	}
	if ev.State != store.EventQueued || len(starts) > 0 || len(running) == 0 {
		return starts, nil
	}
	// Launch another run only when the run cap is what holds the target
	// back: a disabled pipeline or a free slot is not unblocked by it.
	p, err := e.Store.GetPipeline(ctx, d.pipeline)
	if err != nil {
		return starts, err
	}
	if p.Enabled && len(running) >= p.RunLimit() {
		starts[running[0]] = true
	}
	return starts, nil
}

// advanceScope selects the runs advanceAll advances and how.
type advanceScope struct {
	only     map[int64]bool // nil: every running run
	pipeline string         // "": every pipeline
	// launch lets the runs start ready stages; otherwise they only fold
	// finished attempts, honour cancels and settle.
	launch bool
	// settled, if set, is told each run the pass settled.
	settled func(runID int64)
}

// advanceAll advances every running run in scope. busy reports whether any
// of them is still running afterwards.
func (e *Engine) advanceAll(ctx context.Context, scope advanceScope) (busy bool, err error) {
	runs, err := e.Store.ActiveRuns(ctx, scope.pipeline)
	if err != nil {
		return e.inflightCount() > 0, err
	}
	var errs []error
	for _, r := range runs {
		if scope.only != nil && !scope.only[r.ID] {
			continue
		}
		running, err := e.advance(ctx, r, scope.launch)
		if err != nil {
			errs = append(errs, fmt.Errorf("run %d: %w", r.ID, err))
		} else if !running && scope.settled != nil {
			scope.settled(r.ID)
		}
		busy = busy || running
	}
	return busy || e.inflightCount() > 0, errors.Join(errs...)
}
