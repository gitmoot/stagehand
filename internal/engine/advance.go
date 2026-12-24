package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
	"github.com/gitmoot/stagehand/internal/store"
)

// advance moves one running run forward: fold finished attempts, honour a
// cancel request, start ready stages, and settle the run once nothing runs.
// With start false it launches nothing: it still folds finished attempts and
// honours a cancel request for stages this engine started, and leaves pending
// stages to a later pass that may start them. It reports whether the run is
// still running.
func (e *Engine) advance(ctx context.Context, run store.Run, start bool) (bool, error) {
	sp, err := spec.Load(run.SpecYAML)
	if err != nil {
		return false, e.Store.FinishRun(ctx, run.ID, store.RunFailed, "", "stored spec no longer loads: "+err.Error(), e.now())
	}
	stages, err := e.Store.ListStages(ctx, run.ID)
	if err != nil {
		return true, err
	}
	attempts, err := e.Store.ListAttempts(ctx, run.ID)
	if err != nil {
		return true, err
	}
	latest := latestAttempts(attempts)

	if run.CancelRequested {
		e.mu.Lock()
		for k, f := range e.inflight {
			if k.run == run.ID {
				f.cancel(errCancelled)
			}
		}
		e.mu.Unlock()
	}

	// Fold attempts that finished.
	for i := range stages {
		st := &stages[i]
		if st.State != store.StageRunning {
			continue
		}
		a, ok := latest[st.StageID]
		if !ok || a.Attempt != st.Attempts {
			if err := e.foldStage(ctx, st, store.StageFailed, "no record of the running attempt", nil, nil); err != nil {
				return true, err
			}
			continue
		}
		if a.State == store.AttemptRunning {
			continue // still executing (or waiting for Recover after a crash)
		}
		stg, _ := sp.Stage(st.StageID)
		var state string
		var needs []string
		var limitedUntil *time.Time
		summary := a.Summary
		spent := attemptsSpent(stg, *st, attempts)
		switch a.State {
		case store.AttemptSucceeded:
			state = store.StageSucceeded
		case store.AttemptBlocked:
			state = store.StageBlocked
			if a.NeedsJSON != "" {
				_ = json.Unmarshal([]byte(a.NeedsJSON), &needs)
			}
		case store.AttemptCancelled:
			state = store.StageCancelled
		case store.AttemptFailed:
			state = store.StageFailed
			// The retry budget counts attempts since the last resume, less
			// the ones that only waited out a usage limit and the ones that
			// started nothing.
			if !run.CancelRequested && !spent && st.Attempts-st.RetryBase-st.LimitWaits-deferredSince(attempts, st.StageID, st.RetryBase) <= stg.Retry {
				state = store.StagePending
				e.Log.Info("stage will retry", "run", run.ID, "stage", st.StageID, "attempt", st.Attempts, "summary", a.Summary)
			}
		case store.AttemptLimited:
			if spent {
				// No attempt is left to run after the limit, now or by resume.
				state, summary = store.StageFailed, fmt.Sprintf("%s (max_attempts %d reached)", a.Summary, stg.AttemptLimit())
				if run.EventID == 0 {
					// Slots during the limit are still skipped.
					limitedUntil = a.LimitedUntil
				}
			} else {
				state, summary, limitedUntil = e.foldLimited(run, st, a)
			}
		case store.AttemptDeferred:
			state, summary, limitedUntil = e.foldDeferred(run, st, a, attempts)
		default: // interrupted: never retried automatically
			state = store.StageFailed
		}
		if err := e.foldStage(ctx, st, state, summary, needs, limitedUntil); err != nil {
			return true, err
		}
	}

	running := 0
	for _, st := range stages {
		if st.State == store.StageRunning {
			running++
		}
	}

	if run.CancelRequested {
		if running > 0 {
			return true, nil
		}
		for i := range stages {
			if stages[i].State == store.StagePending {
				if err := e.foldStage(ctx, &stages[i], store.StageCancelled, "cancelled before it ran", nil, nil); err != nil {
					return true, err
				}
			}
		}
		e.Log.Info("run cancelled", "run", run.ID)
		return false, e.Store.FinishRun(ctx, run.ID, store.RunCancelled, "", errCancelled.Error(), e.now())
	}

	// A retained skip list (#70) that no longer passes the checks it passed
	// when it was stored (a damaged database) fails the stage that wrote
	// it, and none of the list applies.
	waived, refused := waivers(sp, stages, latest)
	for i := range stages {
		if reason, ok := refused[stages[i].StageID]; ok {
			if err := e.foldStage(ctx, &stages[i], store.StageFailed, reason, nil, nil); err != nil {
				return true, err
			}
		}
	}
	state := map[string]string{}
	for _, st := range stages {
		state[st.StageID] = st.State
	}
	passed := continuedPast(sp, stages, latest)
	held := heldBack(sp, stages, passed)
	// A ready stage that a succeeded upstream stage said is not needed (#70)
	// is recorded succeeded without running. In dependency order a waived
	// stage's needs are settled before it is reached, so one pass skips a
	// whole chain of them however the spec declares it.
	if anyWaivable(stages, waived) {
		byID := make(map[string]*store.RunStage, len(stages))
		for i := range stages {
			byID[stages[i].StageID] = &stages[i]
		}
		for _, i := range sp.InDependencyOrder() {
			stg := &sp.Stages[i]
			by, ok := waived[stg.ID]
			st := byID[stg.ID]
			if !ok || st == nil || !waivable(st) || !needsMet(stg.Needs, state, passed) {
				continue
			}
			if err := e.foldStage(ctx, st, store.StageSucceeded, "skipped: "+by+" said it is not needed", nil, nil); err != nil {
				return true, err
			}
			state[stg.ID] = store.StageSucceeded
		}
	}

	// max_attempts holds here, whatever set the stage back to pending: Resume
	// refuses a spent stage, but on attempts it read before its write.
	capped := false
	for i := range stages {
		st := &stages[i]
		stg, ok := sp.Stage(st.StageID)
		if !ok || st.State != store.StagePending || !needsMet(stg.Needs, state, passed) || held[st.StageID] || !attemptsSpent(stg, *st, attempts) {
			continue
		}
		if err := e.foldStage(ctx, st, store.StageFailed, fmt.Sprintf("max_attempts %d reached", stg.AttemptLimit()), nil, nil); err != nil {
			return true, err
		}
		state[st.StageID], capped = store.StageFailed, true
	}
	if capped {
		passed = continuedPast(sp, stages, latest)
		held = heldBack(sp, stages, passed)
	}

	// Start every pending stage whose needs all succeeded (or failed with
	// on_fail: continue).
	waiting := false
	for i := range stages {
		st := &stages[i]
		if st.State != store.StagePending {
			continue
		}
		stg, ok := sp.Stage(st.StageID)
		if !ok {
			if err := e.foldStage(ctx, st, store.StageFailed, "stage is not in the run's spec", nil, nil); err != nil {
				return true, err
			}
			continue
		}
		if !needsMet(stg.Needs, state, passed) || held[st.StageID] {
			continue
		}
		if st.LimitedUntil != nil && e.now().Before(*st.LimitedUntil) {
			// Waiting out a short usage limit or a deferred retry: take no
			// slot, keep the run open, and wake the loop when it ends.
			waiting = true
			e.noteDue(*st.LimitedUntil)
			continue
		}
		if !start {
			// Not ours to launch: the stage can still run, so the run stays
			// open for a pass that may start it. A run with nothing running
			// and nothing that can run settles below as usual.
			waiting = true
			continue
		}
		if e.stopping.Load() {
			// Shutting down: start nothing. The run stays running and the
			// next runner picks it up from here.
			return true, nil
		}
		if !e.reserve(stg.Kind()) {
			// The executor is at its limit (e.g. one sandbox at a time):
			// stay pending, and keep the run open until a slot frees.
			waiting = true
			continue
		}
		launched, err := e.start(ctx, run, sp, stg, st)
		if !launched {
			e.unreserve(stg.Kind())
		}
		if err != nil {
			return true, err
		}
		state[st.StageID] = store.StageRunning
		running++
	}
	if running > 0 || waiting {
		return true, nil
	}

	// Nothing runs and nothing can start: settle. A stage that failed with
	// on_fail: continue does not stop the run from succeeding.
	allOK := true
	for _, st := range stages {
		if st.State != store.StageSucceeded && !passed[st.StageID] {
			allOK = false
		}
	}
	if allOK {
		e.Log.Info("run succeeded", "run", run.ID, "continued_past", len(passed))
		if err := e.Store.FinishRun(ctx, run.ID, store.RunSucceeded, "", "", e.now()); err != nil {
			return false, err
		}
		if run.EventID != 0 {
			// Retention (owner, 6 Nov): a succeeded event run's payload and
			// files go at once. A failure here is retried by the sweep.
			if err := e.deleteRunFiles(ctx, run.ID); err != nil {
				e.Log.Error("retention; the sweep will retry", "run", run.ID, "err", err)
			}
		}
		return false, nil
	}
	final := store.RunBlocked
	var haltStage, haltReason string
	// The stage a usage limit skipped (the latest limit, if several). The
	// run ends skipped only if nothing else needs attention: a failed or
	// blocked stage keeps the run failed or blocked, and resumable.
	var limitStage string
	var limitUntil time.Time
	needsAttention := false
	for _, st := range stages {
		if passed[st.StageID] {
			continue
		}
		switch st.State {
		case store.StageFailed, store.StageCancelled:
			final = store.RunFailed
			needsAttention = true
		case store.StageBlocked:
			needsAttention = true
		case store.StageSkipped:
			if st.LimitedUntil != nil && (limitStage == "" || st.LimitedUntil.After(limitUntil)) {
				limitStage, limitUntil = st.StageID, *st.LimitedUntil
			}
		}
	}
	if !needsAttention && limitStage != "" {
		reason := store.UsageLimitReason(limitUntil)
		for i := range stages {
			if stages[i].State == store.StagePending {
				if err := e.foldStage(ctx, &stages[i], store.StageSkipped, "not run: "+reason, nil, nil); err != nil {
					return true, err
				}
			}
		}
		e.Log.Info("run skipped", "run", run.ID, "stage", limitStage, "reason", reason)
		return false, e.Store.FinishRunLimited(ctx, run.ID, store.RunSkipped, limitStage, reason, limitUntil, e.now())
	}
	var cappedUntil *time.Time // the limit that ended a stage's last attempt
	for _, st := range stages {
		if passed[st.StageID] {
			continue
		}
		if st.State == store.StageFailed || st.State == store.StageBlocked || st.State == store.StageCancelled {
			haltStage, haltReason = st.StageID, st.State+": "+st.Summary
			break
		}
	}
	for _, st := range stages {
		if st.State == store.StageFailed && st.LimitedUntil != nil && (cappedUntil == nil || st.LimitedUntil.After(*cappedUntil)) {
			cappedUntil = st.LimitedUntil
		}
	}
	for i := range stages {
		if stages[i].State == store.StagePending {
			if err := e.foldStage(ctx, &stages[i], store.StageSkipped, "not run: an upstream stage did not succeed", nil, nil); err != nil {
				return true, err
			}
		}
	}
	e.Log.Warn("run parked", "run", run.ID, "state", final, "stage", haltStage, "reason", haltReason)
	haltReason = strings.TrimSuffix(haltReason, ": ")
	if cappedUntil != nil {
		return false, e.Store.FinishRunLimited(ctx, run.ID, final, haltStage, haltReason, *cappedUntil, e.now())
	}
	return false, e.Store.FinishRun(ctx, run.ID, final, haltStage, haltReason, e.now())
}

// foldDeferred decides what an attempt that started nothing (its backend
// refused for now) does to its stage: the stage stays pending until the
// attempt's LimitedUntil, then tries again, outside its retry budget and
// taking no execution slot meanwhile. Once its attempts have been deferred
// without a break for DeferLimit, the stage fails instead; that failure is
// the runner's, so on_fail: continue does not cover it. A cancel ends the
// pending stage as usual.
func (e *Engine) foldDeferred(run store.Run, st *store.RunStage, a store.Attempt, attempts []store.Attempt) (state, summary string, until *time.Time) {
	end := e.now()
	if a.FinishedAt != nil {
		end = *a.FinishedAt
	}
	since := deferredStreakStart(attempts, st.StageID, st.RetryBase, a)
	if limit := e.deferLimit(); end.Sub(since) >= limit {
		e.Log.Warn("stage gives up on a backend that refuses to start it", "run", run.ID, "stage", st.StageID, "since", since)
		return store.StageFailed, fmt.Sprintf("%s (deferred since %s, over %s)", a.Summary, since.UTC().Format(time.RFC3339), limit), nil
	}
	next := end
	if a.LimitedUntil != nil {
		next = *a.LimitedUntil
	}
	e.Log.Info("stage deferred; it tries again later", "run", run.ID, "stage", st.StageID, "attempt", a.Attempt, "until", next, "summary", a.Summary)
	return store.StagePending, a.Summary, &next
}

// attemptsSpent reports whether a stage has used up its max_attempts. Every
// attempt in the run counts, those before a resume too, except the ones that
// started nothing (deferred).
func attemptsSpent(stg spec.Stage, st store.RunStage, attempts []store.Attempt) bool {
	limit := stg.AttemptLimit()
	return limit > 0 && st.Attempts-deferredSince(attempts, st.StageID, 0) >= limit
}

// deferredStreakStart is when the unbroken run of deferred attempts ending
// with a began: the start of the earliest of them, counting only attempts
// after number base (the last resume gives the stage a fresh limit). An
// attempt that started more than deferGap after the time its predecessor
// asked for breaks the streak: the time between was not spent trying.
func deferredStreakStart(attempts []store.Attempt, stageID string, base int, a store.Attempt) time.Time {
	since := a.StartedAt
	byNumber := map[int]store.Attempt{}
	for _, x := range attempts {
		if x.StageID == stageID {
			byNumber[x.Attempt] = x
		}
	}
	next := a
	for n := a.Attempt - 1; n > base; n-- {
		x, ok := byNumber[n]
		if !ok || x.State != store.AttemptDeferred {
			return since
		}
		if x.LimitedUntil == nil || next.StartedAt.Sub(*x.LimitedUntil) > deferGap {
			return since
		}
		since, next = x.StartedAt, x
	}
	return since
}

// deferredSince counts a stage's deferred attempts after attempt number
// base (its last resume).
func deferredSince(attempts []store.Attempt, stageID string, base int) int {
	n := 0
	for _, a := range attempts {
		if a.StageID == stageID && a.Attempt > base && a.State == store.AttemptDeferred {
			n++
		}
	}
	return n
}

// foldLimited decides what a usage-limited attempt does to its stage. A
// short limit (the provider asked for at most UsageLimitWait) is waited out
// once per execution (since the run started or was last resumed): the stage
// stays pending until the limit ends, then retries outside its retry budget.
// Otherwise (a long limit, a second one, or a run being cancelled) the stage
// is skipped, which ends the run skipped. An event run's stage blocks
// instead: the event is not delivered again, so its run must stay resumable.
//
// Short or long is the provider's requested wait, never the time left: a
// fold delayed by a restart must not turn a 5h limit into a short wait.
func (e *Engine) foldLimited(run store.Run, st *store.RunStage, a store.Attempt) (state, summary string, until *time.Time) {
	end, requested := e.now(), time.Duration(0)
	if a.LimitedUntil != nil {
		end = *a.LimitedUntil
		finished := e.now()
		if a.FinishedAt != nil {
			finished = *a.FinishedAt
		}
		requested = end.Sub(finished)
	}
	if !run.CancelRequested && requested <= e.usageLimitWait() && st.LimitWaits == 0 {
		st.LimitWaits++
		e.Log.Info("stage waits out a usage limit", "run", run.ID, "stage", st.StageID, "attempt", a.Attempt, "until", end)
		return store.StagePending, a.Summary, &end
	}
	reason := store.UsageLimitReason(end)
	if run.EventID != 0 {
		return store.StageBlocked, reason + "; resume after it", nil
	}
	return store.StageSkipped, reason, &end
}

// foldStage records a stage's new state. limitedUntil is kept only when
// given: every other transition clears it.
func (e *Engine) foldStage(ctx context.Context, st *store.RunStage, state, summary string, needs []string, limitedUntil *time.Time) error {
	st.State = state
	st.Summary = summary
	st.LimitedUntil = limitedUntil
	st.NeedsJSON = ""
	if len(needs) > 0 {
		raw, _ := json.Marshal(needs)
		st.NeedsJSON = string(raw)
	}
	if state == store.StagePending {
		st.FinishedAt = nil
	} else {
		now := e.now()
		st.FinishedAt = &now
	}
	return e.Store.UpdateStage(ctx, *st)
}

// checkSkip refuses a skip list unless every name is a stage that needs from,
// directly or through other stages (#70). An empty name is refused too.
func checkSkip(sp spec.Spec, from string, skip []string) error {
	downstream := map[string]bool{}
	for _, id := range sp.Dependents(from) {
		if id != from {
			downstream[id] = true
		}
	}
	for _, id := range skip {
		if !downstream[id] {
			return fmt.Errorf("skip: %q is not a stage that needs %s", id, from)
		}
	}
	return nil
}

// waivers reads the retained skip decisions (#70). waived maps each stage
// some succeeded stage said is not needed to the first such stage in spec
// order. Only the attempt that made a stage succeed since its last reset
// counts: a stage rerun by resume decides again, and one waived after a
// resume has no decision of its own.
//
// A stored list is checked again as a whole, the same way as when it was
// stored: a damaged one must not skip stages its stage never named, nor
// stages outside its reach. refused maps each stage whose list fails to
// the reason; nothing on that list is applied.
func waivers(sp spec.Spec, stages []store.RunStage, latest map[string]store.Attempt) (waived, refused map[string]string) {
	for i := range stages {
		st := &stages[i]
		a, ok := latest[st.StageID]
		if st.State != store.StageSucceeded || st.Attempts <= st.RetryBase || !ok || a.Attempt != st.Attempts ||
			a.State != store.AttemptSucceeded || a.SkipJSON == "" {
			continue
		}
		skip, err := storedSkip(sp, st.StageID, a.SkipJSON)
		if err != nil {
			if refused == nil {
				refused = map[string]string{}
			}
			refused[st.StageID] = err.Error()
			continue
		}
		for _, id := range skip {
			if _, seen := waived[id]; !seen {
				if waived == nil {
					waived = map[string]string{}
				}
				waived[id] = st.StageID
			}
		}
	}
	return waived, refused
}

// storedSkip decodes the skip list from's attempt stored and checks it: a
// non-empty list of stage names, each downstream of from. A null item
// decodes into a fresh slice as "", which checkSkip refuses like any name
// that is not a stage.
func storedSkip(sp spec.Spec, from, raw string) ([]string, error) {
	var skip []string
	if err := json.Unmarshal([]byte(raw), &skip); err != nil || len(skip) == 0 {
		return nil, fmt.Errorf("stored skip list %q is not a list of stage names", raw)
	}
	if err := checkSkip(sp, from, skip); err != nil {
		return nil, fmt.Errorf("stored skip list %q refused: %v", raw, err)
	}
	return skip, nil
}

// heldBack is every stage downstream of one that did not succeed, other
// than one that failed with on_fail: continue (passed). Within
// one execution such a stage cannot have succeeded descendants, except
// those a resume retained when a stage before them now fails, such as the
// writer of a refused skip list. Those descendants must not let the stages
// after them start: a stage waits for everything before it, not only for
// its direct needs.
func heldBack(sp spec.Spec, stages []store.RunStage, passed map[string]bool) map[string]bool {
	var held map[string]bool
	for _, st := range stages {
		switch st.State {
		case store.StagePending, store.StageRunning, store.StageSucceeded:
			continue
		}
		if held[st.StageID] || passed[st.StageID] {
			continue
		}
		for _, id := range sp.Dependents(st.StageID) {
			if held == nil {
				held = map[string]bool{}
			}
			held[id] = true
		}
	}
	return held
}

// waivable reports whether a waiver may settle st: pending and not forced by
// resume --from. A held-back stage needs nothing more: settling it starts
// nothing, and the stages after it are held back too.
func waivable(st *store.RunStage) bool {
	return st.State == store.StagePending && !st.Forced
}

// anyWaivable reports whether some waived stage could be settled now, so a
// pass with nothing to settle skips ordering the stages.
func anyWaivable(stages []store.RunStage, waived map[string]string) bool {
	if len(waived) == 0 {
		return false
	}
	for i := range stages {
		if _, ok := waived[stages[i].StageID]; ok && waivable(&stages[i]) {
			return true
		}
	}
	return false
}

// needsMet reports whether every stage in needs has succeeded, or failed
// with on_fail: continue.
func needsMet(needs []string, state map[string]string, passed map[string]bool) bool {
	for _, n := range needs {
		if state[n] != store.StageSucceeded && !passed[n] {
			return false
		}
	}
	return true
}

// latestAttempts is each stage's newest attempt.
func latestAttempts(attempts []store.Attempt) map[string]store.Attempt {
	latest := map[string]store.Attempt{}
	for _, a := range attempts {
		if cur, ok := latest[a.StageID]; !ok || a.Attempt > cur.Attempt {
			latest[a.StageID] = a
		}
	}
	return latest
}

// continuedPast is the stages that failed with on_fail: continue. For the
// stages after them and for the run they count as done; they hold back
// nothing and halt nothing.
//
// Only a stage whose own last attempt failed counts (#84). A stage failed
// for any other reason (its attempt interrupted by a runner stop or crash,
// no record of its attempt, a refused stored skip list) did not get its
// chance to run, so it parks the run as it would without on_fail, and a
// resume reruns it.
func continuedPast(sp spec.Spec, stages []store.RunStage, latest map[string]store.Attempt) map[string]bool {
	var passed map[string]bool
	for _, st := range stages {
		if st.State != store.StageFailed {
			continue
		}
		if a, ok := latest[st.StageID]; !ok || a.Attempt != st.Attempts || a.State != store.AttemptFailed {
			continue
		}
		if stg, ok := sp.Stage(st.StageID); ok && stg.ContinuesOnFailure() {
			if passed == nil {
				passed = map[string]bool{}
			}
			passed[st.StageID] = true
		}
	}
	return passed
}

// start records a new attempt for st and launches it. launched reports
// whether its goroutine is running (and now owns the execution slot).
func (e *Engine) start(ctx context.Context, run store.Run, sp spec.Spec, stg spec.Stage, st *store.RunStage) (launched bool, err error) {
	now := e.now()
	st.Attempts++
	if st.StartedAt == nil {
		st.StartedAt = &now
	}
	runDir := e.RunDir(run.ID)
	workDir := filepath.Join(runDir, "work")
	logPath := filepath.Join(runDir, "logs", fmt.Sprintf("%s.%d.log", stg.ID, st.Attempts))
	resultPath := filepath.Join(runDir, "results", fmt.Sprintf("%s.%d.json", stg.ID, st.Attempts))
	a := store.Attempt{RunID: run.ID, StageID: stg.ID, Attempt: st.Attempts, State: store.AttemptRunning, LogPath: logPath, StartedAt: now}
	if err := e.Store.StartAttempt(ctx, *st, a); err != nil {
		st.Attempts--
		return false, err
	}
	st.State = store.StageRunning
	st.LimitedUntil = nil

	fail := func(summary string) (bool, error) {
		end := e.now()
		a.State, a.Summary, a.FinishedAt = store.AttemptFailed, summary, &end
		e.Log.Error("stage could not start", "run", run.ID, "stage", stg.ID, "err", summary)
		err := e.Store.FinishAttempt(ctx, a)
		e.signal()
		return false, err
	}
	for _, d := range []string{workDir, filepath.Dir(logPath), filepath.Dir(resultPath)} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return fail("create run directory: " + err.Error())
		}
	}
	var acct *stage.Account
	if sp.User != "" {
		var err error
		if acct, err = lookupAccount(sp.User); err != nil {
			return fail(err.Error())
		}
		if err := e.admit(acct, runDir, workDir, filepath.Dir(resultPath)); err != nil {
			return fail("hand the run directory to " + acct.Name + ": " + err.Error())
		}
	}
	ex := e.Executors[stg.Kind()]
	if ex == nil {
		return fail(fmt.Sprintf("no %s executor is configured on this runner", stg.Kind()))
	}
	var env []string
	if stg.Kind() == spec.KindShell {
		var err error
		var ev *store.Event
		if run.EventID != 0 {
			got, err := e.Store.GetEvent(ctx, run.EventID)
			if err != nil {
				return fail("load event: " + err.Error())
			}
			if got.PayloadDeletedAt != nil {
				return fail("the event's payload was deleted; this run cannot continue")
			}
			ev = &got
			if acct != nil {
				if ev.PayloadPath, err = admitEvent(acct, ev.PayloadPath, runDir); err != nil {
					return fail("hand the event to " + acct.Name + ": " + err.Error())
				}
			}
		}
		if env, err = e.stageEnv(run, ev, sp, stg, st.Attempts, workDir, resultPath, acct); err != nil {
			return fail(err.Error())
		}
	}
	var tracked []string // guarded by e.mu
	job := stage.Job{
		RunID: run.ID, Pipeline: run.Pipeline, Stage: stg, Attempt: st.Attempts,
		WorkDir: workDir, LogPath: logPath, ResultPath: resultPath, SourceDir: run.SourceDir, Env: env, User: acct,
		Track: func(resource string) error {
			e.mu.Lock()
			e.liveResources[resource] = true
			tracked = append(tracked, resource)
			e.mu.Unlock()
			return e.Store.TrackResource(context.Background(), run.ID, stg.ID, a.Attempt, resource, e.now())
		},
		Release: func(resource string) {
			if err := e.Store.ReleaseResource(context.Background(), resource); err != nil {
				e.Log.Error("release resource; the cleanup sweep will retry it", "resource", resource, "err", err)
			}
		},
	}

	timeout := stg.TimeoutDuration()
	base, cancel := context.WithCancelCause(context.Background())
	jctx, stopTimer := context.WithTimeoutCause(base, timeout, fmt.Errorf("timed out after %s", timeout))
	key := flightKey{run.ID, stg.ID}
	e.mu.Lock()
	e.inflight[key] = flight{attempt: a.Attempt, cancel: cancel}
	e.mu.Unlock()
	e.wg.Add(1)
	e.Log.Info("stage started", "run", run.ID, "stage", stg.ID, "attempt", a.Attempt, "kind", stg.Kind())

	go func() {
		defer e.wg.Done()
		res := ex.Execute(jctx, job)
		cause := context.Cause(jctx)
		stopTimer()
		cancel(nil)

		end := e.now()
		a.FinishedAt = &end
		a.ExitCode = res.ExitCode
		a.Cost, a.InputTokens, a.OutputTokens = res.Cost, res.InputTokens, res.OutputTokens
		a.Summary = res.Summary
		if res.Usage != nil {
			raw, _ := json.Marshal(res.Usage)
			a.UsageJSON = string(raw)
		}
		switch {
		case errors.Is(cause, errCancelled):
			a.State, a.Summary = store.AttemptCancelled, errCancelled.Error()
		case errors.Is(cause, errStopping):
			a.State, a.Summary = store.AttemptInterrupted, errStopping.Error()
		case res.Outcome == stage.Succeeded:
			a.State = store.AttemptSucceeded
			if len(res.Skip) > 0 {
				if err := checkSkip(sp, stg.ID, res.Skip); err != nil {
					// A failed attempt: retried like any other, and
					// nothing in the list is applied.
					a.State, a.Summary = store.AttemptFailed, err.Error()
				} else {
					raw, _ := json.Marshal(res.Skip)
					a.SkipJSON = string(raw)
				}
			}
		case res.Outcome == stage.Blocked:
			a.State = store.AttemptBlocked
			if len(res.Needs) > 0 {
				raw, _ := json.Marshal(res.Needs)
				a.NeedsJSON = string(raw)
			}
		case res.Outcome == stage.Limited:
			a.State = store.AttemptLimited
			until := end.Add(res.RetryAfter)
			a.LimitedUntil = &until
		case res.Outcome == stage.Deferred:
			a.State = store.AttemptDeferred
			until := end.Add(res.RetryAfter)
			a.LimitedUntil = &until
		default:
			a.State = store.AttemptFailed
			if a.Summary == "" {
				a.Summary = "failed"
			}
		}
		if err := e.Store.FinishAttempt(context.Background(), a); err != nil {
			e.Log.Error("record attempt", "run", run.ID, "stage", stg.ID, "err", err)
		}
		e.Log.Info("stage finished", "run", run.ID, "stage", stg.ID, "attempt", a.Attempt, "state", a.State,
			"exit", exitString(a.ExitCode), "cost", a.Cost, "summary", firstLine(a.Summary))

		if e.afterFinishAttempt != nil {
			e.afterFinishAttempt(run.ID, stg.ID, a.Attempt)
		}
		e.mu.Lock()
		// Once the result is recorded, a retry may already have taken this
		// key; its entry is not ours to remove, or cancel and shutdown would
		// no longer reach it.
		if f, ok := e.inflight[key]; ok && f.attempt == a.Attempt {
			delete(e.inflight, key)
		}
		e.running[stg.Kind()]--
		for _, r := range tracked {
			delete(e.liveResources, r)
		}
		e.mu.Unlock()
		e.signal()
	}()
	return true, nil
}

func exitString(code *int) string {
	if code == nil {
		return "-"
	}
	return fmt.Sprint(*code)
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// stageEnv builds a shell stage's complete environment: BaseEnv, with the
// home and name of the pipeline's own account if it has one, the
// STAGEHAND_* variables, then each env_keys entry from env_file (preferred) or
// the spec's env defaults. A listed key found in neither is an error.
func (e *Engine) stageEnv(run store.Run, ev *store.Event, sp spec.Spec, stg spec.Stage, attempt int, workDir, resultPath string, acct *stage.Account) ([]string, error) {
	vars := map[string]string{}
	var order []string
	set := func(k, v string) {
		if _, ok := vars[k]; !ok {
			order = append(order, k)
		}
		vars[k] = v
	}
	for _, kv := range e.BaseEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			set(k, v)
		}
	}
	if acct != nil {
		set("HOME", acct.Home)
		set("USER", acct.Name)
		set("LOGNAME", acct.Name)
	}
	set("STAGEHAND_PIPELINE", run.Pipeline)
	set("STAGEHAND_RUN_ID", fmt.Sprint(run.ID))
	set("STAGEHAND_STAGE", stg.ID)
	set("STAGEHAND_ATTEMPT", fmt.Sprint(attempt))
	set("STAGEHAND_WORK", workDir)
	set("STAGEHAND_RESULT", resultPath)
	set("STAGEHAND_TRIGGER", run.Trigger)
	if ev != nil {
		// The payload is passed only as a path: stagehand never puts event
		// content into a command line or environment value.
		set("STAGEHAND_EVENT_ID", ev.Key)
		set("STAGEHAND_EVENT_FILE", ev.PayloadPath)
		set("STAGEHAND_EVENT_CONTENT_TYPE", ev.ContentType)
	}
	if len(stg.EnvKeys) > 0 {
		var secrets map[string]string
		if sp.EnvFile != "" {
			var err error
			if secrets, err = ReadEnvFile(sp.EnvFile); err != nil {
				return nil, err
			}
		}
		for _, k := range stg.EnvKeys {
			if v, ok := secrets[k]; ok {
				set(k, v)
			} else if v, ok := sp.Env[k]; ok {
				set(k, v)
			} else {
				return nil, fmt.Errorf("env key %s is in neither env_file nor env", k)
			}
		}
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+"="+vars[k])
	}
	return out, nil
}

// ---- schedule ----

func (e *Engine) schedule(ctx context.Context) error {
	pipelines, err := e.Store.ListPipelines(ctx)
	if err != nil {
		return err
	}
	now := e.now()
	var errs []error
	for _, p := range pipelines {
		if !p.Enabled || p.NextDueAt == nil || now.Before(*p.NextDueAt) {
			continue
		}
		sp, err := spec.Load(p.SpecYAML)
		if err != nil || sp.Schedule == nil {
			continue
		}
		running, scheduled, err := e.Store.RunSlots(ctx, p.Name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !scheduleCanFire(sp, p, running, scheduled, now) {
			continue // fire once a scheduled run settles and a slot is free
		}
		if full, err := e.DayFull(ctx, p); err != nil || full {
			errs = append(errs, err)
			continue // the slot stays due until the next UTC day
		}
		if sp.Events != nil {
			ev, err := e.Store.OldestQueuedEvent(ctx, p.Name)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if eventBeforeSchedule(ev, p) {
				continue // an older event goes first; the schedule stays due
			}
		}
		until, err := e.limitedSlot(ctx, p.Name, sp, now)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		// The slot is recorded only if the pipeline is still as read here
		// (same spec and source directory, same due time, enabled), and the
		// due time moves only with the run or skip that records it: losing a
		// race to a replacement, a disable or another start changes nothing.
		slot := store.DueSlot{Due: *p.NextDueAt, Next: NextDue(*sp.Schedule, now, e.Jitter)}
		if until != nil {
			// A usage limit still holds: record the slot as skipped,
			// without starting anything, and move on to the next slot in
			// the same transaction, so a slot is never recorded twice.
			_, err = e.skipRun(ctx, p, sp, *until, slot)
		} else {
			_, err = e.scheduleRun(ctx, p, sp, slot)
		}
		if err != nil && !errors.Is(err, store.ErrActiveRun) && !errors.Is(err, store.ErrStale) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// limitedSlot is when the usage limit last recorded on the pipeline ends, if
// it is still in force and the spec has an agent stage it would stop; nil
// otherwise.
func (e *Engine) limitedSlot(ctx context.Context, name string, sp spec.Spec, now time.Time) (*time.Time, error) {
	hasAgent := false
	for _, stg := range sp.Stages {
		if stg.Kind() == spec.KindAgent {
			hasAgent = true
			break
		}
	}
	if !hasAgent {
		return nil, nil
	}
	until, err := e.Store.PipelineLimitedUntil(ctx, name)
	if err != nil || until == nil || !until.After(now) {
		return nil, err
	}
	return until, nil
}

// NextDue is the due time after a run fired at now: now+interval without
// `at`, else the first anchored slot after now; plus jitter.
func NextDue(sc spec.Schedule, now time.Time, jitter func(time.Duration) time.Duration) time.Time {
	interval, j, at := sc.Durations()
	base := now.Add(interval)
	if !at.IsZero() {
		base = nextSlot(at, interval, now)
	}
	return base.Add(jitter(j)).UTC()
}

// nextSlot is the first at+k*interval strictly after now (at itself if now is
// before it).
func nextSlot(at time.Time, interval time.Duration, now time.Time) time.Time {
	if now.Before(at) {
		return at
	}
	diff := now.Sub(at)
	// Validation keeps `at` within 2000–2200, so this only trips on a broken
	// clock; never return a time that is not in the future.
	if diff >= time.Duration(math.MaxInt64)-interval {
		return now.Add(interval)
	}
	k := diff/interval + 1
	return at.Add(k * interval)
}

// firstDue is the due time when a pipeline is enabled: now without `at` (run
// at once, as Gitmoot does), else the next slot; nil without a schedule.
func firstDue(sc *spec.Schedule, now time.Time, jitter func(time.Duration) time.Duration) *time.Time {
	if sc == nil {
		return nil
	}
	_, j, at := sc.Durations()
	t := now
	if !at.IsZero() {
		t = nextSlot(at, mustInterval(sc), now).Add(jitter(j))
	}
	t = t.UTC()
	return &t
}

// rescheduled is the due time after an enabled pipeline's schedule changed:
// the next interval or slot, never at once.
func rescheduled(sc *spec.Schedule, now time.Time, jitter func(time.Duration) time.Duration) *time.Time {
	if sc == nil {
		return nil
	}
	t := NextDue(*sc, now, jitter)
	return &t
}

func mustInterval(sc *spec.Schedule) time.Duration {
	interval, _, _ := sc.Durations()
	return interval
}

func sameSchedule(a, b *spec.Schedule) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
