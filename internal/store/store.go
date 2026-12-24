// Package store keeps stagehand's state in one SQLite file (pure-Go driver, no
// cgo): registered pipelines, runs with their spec snapshot, per-stage state
// and every stage attempt.
//
// Several processes may open the store at once (the `serve` loop plus CLI
// commands). Only the process holding the home lock executes stages; others
// only create runs, request cancellation or resume parked runs, each in a
// single transaction.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/gitmoot/stagehand/internal/homelock"
	_ "modernc.org/sqlite"
)

// Run states. Skipped means a provider usage limit stopped the run; it is
// final (not resumable), and the pipeline's next slot runs as usual.
const (
	RunRunning   = "running"
	RunSucceeded = "succeeded"
	RunBlocked   = "blocked"
	RunFailed    = "failed"
	RunCancelled = "cancelled"
	RunSkipped   = "skipped"
)

// Stage states.
const (
	StagePending   = "pending"
	StageRunning   = "running"
	StageSucceeded = "succeeded"
	StageBlocked   = "blocked"
	StageFailed    = "failed"
	StageSkipped   = "skipped"
	StageCancelled = "cancelled"
)

// Attempt states. Interrupted means the runner stopped or crashed while the
// attempt ran; it counts as a failure that parks the run without retry.
// Limited means the model provider refused it with a usage limit until
// LimitedUntil.
const (
	AttemptRunning     = "running"
	AttemptSucceeded   = "succeeded"
	AttemptBlocked     = "blocked"
	AttemptFailed      = "failed"
	AttemptCancelled   = "cancelled"
	AttemptInterrupted = "interrupted"
	AttemptLimited     = "limited"
	// Deferred means the attempt started nothing because the execution
	// backend refused for now (sandboxd draining); the stage tries again
	// after LimitedUntil, outside its retry budget.
	AttemptDeferred = "deferred"
)

var (
	// ErrNotFound is returned when a pipeline or run does not exist.
	ErrNotFound = errors.New("not found")
	// ErrExists is returned when adding a pipeline whose name is taken.
	ErrExists = errors.New("already exists")
	// ErrActiveRun is returned when a pipeline has no free run slot for a
	// new or resumed run; the wrapping error says why.
	ErrActiveRun = errors.New("pipeline has no free run slot")
	// ErrStale is returned when a run would be admitted from a pipeline
	// registration that changed after the caller read it: replaced (spec
	// or source directory), disabled, or, for a scheduled slot, rescheduled.
	ErrStale = errors.New("the pipeline changed after it was read")
	// ErrSkippedRun is returned when resuming a run a usage limit skipped.
	ErrSkippedRun = errors.New("a usage limit skipped this run; a skipped run is not resumable, and the pipeline's next slot runs as usual")
)

// Store is a handle on the state database.
type Store struct {
	db *sql.DB
}

// Open opens (creating if needed) the database at path and applies
// migrations. It migrates only while it holds the lock of the database's
// home: the binary of a process running stages there could not open the
// result (#131).
func Open(ctx context.Context, path string) (*Store, error) {
	dsn := "file:" + path + "?_txlock=immediate" +
		"&_pragma=busy_timeout(15000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One connection: SQLite serializes writers anyway, and a single
	// connection keeps goroutines in this process from deadlocking each other.
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if err := s.migrate(ctx, homelock.Path(filepath.Dir(path))); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate %s: %w", path, err)
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

var migrations = []string{
	`CREATE TABLE pipelines (
		name        TEXT PRIMARY KEY,
		spec_yaml   BLOB NOT NULL,
		spec_hash   TEXT NOT NULL,
		source_dir  TEXT NOT NULL,
		enabled     INTEGER NOT NULL DEFAULT 0,
		next_due_at TEXT,
		created_at  TEXT NOT NULL,
		updated_at  TEXT NOT NULL
	);
	CREATE TABLE runs (
		id               INTEGER PRIMARY KEY AUTOINCREMENT,
		pipeline         TEXT NOT NULL,
		trigger          TEXT NOT NULL,
		spec_yaml        BLOB NOT NULL,
		spec_hash        TEXT NOT NULL,
		source_dir       TEXT NOT NULL,
		state            TEXT NOT NULL,
		halt_stage       TEXT NOT NULL DEFAULT '',
		halt_reason      TEXT NOT NULL DEFAULT '',
		cancel_requested INTEGER NOT NULL DEFAULT 0,
		created_at       TEXT NOT NULL,
		finished_at      TEXT
	);
	CREATE INDEX runs_by_pipeline ON runs(pipeline, id);
	CREATE UNIQUE INDEX runs_one_active ON runs(pipeline) WHERE state = 'running';
	CREATE TABLE run_stages (
		run_id      INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
		stage_id    TEXT NOT NULL,
		position    INTEGER NOT NULL,
		state       TEXT NOT NULL,
		attempts    INTEGER NOT NULL DEFAULT 0,
		retry_base  INTEGER NOT NULL DEFAULT 0,
		summary     TEXT NOT NULL DEFAULT '',
		needs_json  TEXT NOT NULL DEFAULT '',
		started_at  TEXT,
		finished_at TEXT,
		PRIMARY KEY (run_id, stage_id)
	);
	CREATE TABLE stage_attempts (
		run_id        INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
		stage_id      TEXT NOT NULL,
		attempt       INTEGER NOT NULL,
		state         TEXT NOT NULL,
		exit_code     INTEGER,
		cost          REAL NOT NULL DEFAULT 0,
		input_tokens  INTEGER NOT NULL DEFAULT 0,
		output_tokens INTEGER NOT NULL DEFAULT 0,
		log_path      TEXT NOT NULL,
		resource      TEXT NOT NULL DEFAULT '',
		summary       TEXT NOT NULL DEFAULT '',
		needs_json    TEXT NOT NULL DEFAULT '',
		started_at    TEXT NOT NULL,
		finished_at   TEXT,
		PRIMARY KEY (run_id, stage_id, attempt)
	);
	CREATE INDEX stage_attempts_state ON stage_attempts(state);`,
	// 2: cleanup ledger (review round 1).
	`CREATE TABLE pending_cleanups (
		resource    TEXT PRIMARY KEY,
		run_id      INTEGER NOT NULL,
		stage_id    TEXT NOT NULL,
		attempt     INTEGER NOT NULL,
		recorded_at TEXT NOT NULL,
		tries       INTEGER NOT NULL DEFAULT 0,
		last_error  TEXT NOT NULL DEFAULT ''
	);`,
	// 3: event triggers (#18).
	`CREATE TABLE events (
		id                 INTEGER PRIMARY KEY AUTOINCREMENT,
		pipeline           TEXT NOT NULL,
		event_key          TEXT NOT NULL,
		state              TEXT NOT NULL,
		source             TEXT NOT NULL,
		received_at        TEXT NOT NULL,
		content_type       TEXT NOT NULL DEFAULT '',
		payload_path       TEXT NOT NULL DEFAULT '',
		payload_bytes      INTEGER NOT NULL DEFAULT 0,
		payload_sha256     TEXT NOT NULL DEFAULT '',
		payload_deleted_at TEXT,
		run_id             INTEGER,
		UNIQUE (pipeline, event_key)
	);
	CREATE INDEX events_queue ON events(pipeline, state, id);
	ALTER TABLE runs ADD COLUMN event_id INTEGER;
	ALTER TABLE runs ADD COLUMN files_deleted_at TEXT;`,
	// 4: provider usage limits (#33).
	`ALTER TABLE stage_attempts ADD COLUMN limited_until TEXT;
	ALTER TABLE run_stages ADD COLUMN limited_until TEXT;
	ALTER TABLE run_stages ADD COLUMN limit_waits INTEGER NOT NULL DEFAULT 0;
	ALTER TABLE runs ADD COLUMN limited_until TEXT;
	CREATE INDEX runs_limited ON runs(pipeline, limited_until);`,
	// 5: several running runs of one pipeline (#55). The one-running-run
	// unique index goes; run creation and resume check the pipeline's
	// max_running, stored beside its spec, inside their transaction instead.
	`DROP INDEX runs_one_active;
	CREATE INDEX runs_active ON runs(pipeline, state);
	ALTER TABLE pipelines ADD COLUMN max_running INTEGER NOT NULL DEFAULT 1;`,
	// 6 (#70): a succeeded attempt's list of downstream stages it said are
	// not needed, and a stage resume --from named, which runs even so.
	`ALTER TABLE stage_attempts ADD COLUMN skip_json TEXT NOT NULL DEFAULT '';
	ALTER TABLE run_stages ADD COLUMN forced INTEGER NOT NULL DEFAULT 0;`,
	// 7 (#120): max_runs_per_day, stored beside the spec like max_running (0:
	// no ceiling), and how many times each pipeline started or resumed a run
	// on a UTC day. A resume leaves no row of its own in runs, so the starts
	// are counted here.
	`ALTER TABLE pipelines ADD COLUMN max_runs_per_day INTEGER NOT NULL DEFAULT 0;
	CREATE TABLE run_starts (
		pipeline TEXT NOT NULL,
		day      TEXT NOT NULL,
		starts   INTEGER NOT NULL,
		PRIMARY KEY (pipeline, day)
	);`,
	// 8 (#121): what is known of an agent attempt's model calls.
	`ALTER TABLE stage_attempts ADD COLUMN usage_json TEXT NOT NULL DEFAULT '';`,
}

// CheckSchema fails when another binary has migrated the database since it
// was opened. Whoever takes the home lock checks once: from then on nobody
// else can migrate.
func (s *Store) CheckSchema(ctx context.Context) error {
	var version int
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version != len(migrations) {
		return fmt.Errorf("another binary changed the database's schema version to %d; this one needs %d", version, len(migrations))
	}
	return nil
}

func (s *Store) migrate(ctx context.Context, lockPath string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version > len(migrations) {
		return fmt.Errorf("database schema version %d is newer than this binary supports (%d)", version, len(migrations))
	}
	if version == len(migrations) {
		return nil
	}
	lock, err := homelock.TryAcquire(lockPath, homelock.ModeCLI)
	if err != nil {
		hint := ""
		if errors.Is(err, homelock.ErrHeld) {
			hint = "; until that process ends, use its own binary"
		}
		return fmt.Errorf("the database has schema version %d and this binary needs %d, but it cannot be upgraded now: %w%s", version, len(migrations), err, hint)
	}
	defer lock.Release() // after the commit
	for i := version; i < len(migrations); i++ {
		if _, err := tx.ExecContext(ctx, migrations[i]); err != nil {
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, len(migrations))); err != nil {
		return err
	}
	return tx.Commit()
}

// ---- time helpers ----

func fmtTime(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func fmtTimePtr(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return fmtTime(*t)
}

// limitTimeLayout writes limited_until fixed-width in UTC, so the text sorts
// as the time does (RFC3339Nano trims trailing zeros and does not). It still
// parses as RFC 3339.
const limitTimeLayout = "2006-01-02T15:04:05.000000000Z"

func fmtLimitTime(t time.Time) string { return t.UTC().Format(limitTimeLayout) }

func fmtLimitTimePtr(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return fmtLimitTime(*t)
}

func parseTimePtr(ns sql.NullString) (*time.Time, error) {
	if !ns.Valid || ns.String == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, ns.String)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func parseTime(s string) (time.Time, error) { return time.Parse(time.RFC3339Nano, s) }

// ---- pipelines ----

// Pipeline is a registered pipeline.
type Pipeline struct {
	Name      string
	SpecYAML  []byte
	SpecHash  string
	SourceDir string
	Enabled   bool
	NextDueAt *time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
	// MaxRunning is the spec's max_running, stored so run admission reads
	// the current limit inside its own transaction (#55).
	MaxRunning int
	// MaxRunsPerDay is the spec's max_runs_per_day, stored for the same
	// reason; 0 is no ceiling (#120).
	MaxRunsPerDay int
}

// RunLimit is the registered cap on running runs (at least 1), the value
// admission enforces; prechecks use it so they agree with admission.
func (p Pipeline) RunLimit() int { return max(p.MaxRunning, 1) }

const pipelineCols = `name, spec_yaml, spec_hash, source_dir, enabled, next_due_at, created_at, updated_at, max_running, max_runs_per_day`

func scanPipeline(row interface{ Scan(...any) error }) (Pipeline, error) {
	var p Pipeline
	var next sql.NullString
	var created, updated string
	if err := row.Scan(&p.Name, &p.SpecYAML, &p.SpecHash, &p.SourceDir, &p.Enabled, &next, &created, &updated, &p.MaxRunning, &p.MaxRunsPerDay); err != nil {
		return Pipeline{}, err
	}
	var err error
	if p.NextDueAt, err = parseTimePtr(next); err != nil {
		return Pipeline{}, err
	}
	if p.CreatedAt, err = parseTime(created); err != nil {
		return Pipeline{}, err
	}
	if p.UpdatedAt, err = parseTime(updated); err != nil {
		return Pipeline{}, err
	}
	return p, nil
}

// InsertPipeline registers a new pipeline. It fails with ErrExists if the
// name is taken.
func (s *Store) InsertPipeline(ctx context.Context, p Pipeline) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO pipelines (`+pipelineCols+`) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		p.Name, p.SpecYAML, p.SpecHash, p.SourceDir, p.Enabled, fmtTimePtr(p.NextDueAt), fmtTime(p.CreatedAt), fmtTime(p.UpdatedAt), max(p.MaxRunning, 1), p.MaxRunsPerDay)
	if err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed") {
		return fmt.Errorf("pipeline %q %w", p.Name, ErrExists)
	}
	return err
}

// UpdatePipeline rewrites every mutable column of an existing pipeline.
func (s *Store) UpdatePipeline(ctx context.Context, p Pipeline) error {
	res, err := s.db.ExecContext(ctx, `UPDATE pipelines SET spec_yaml=?, spec_hash=?, source_dir=?, enabled=?, next_due_at=?, updated_at=?, max_running=?, max_runs_per_day=? WHERE name=?`,
		p.SpecYAML, p.SpecHash, p.SourceDir, p.Enabled, fmtTimePtr(p.NextDueAt), fmtTime(p.UpdatedAt), max(p.MaxRunning, 1), p.MaxRunsPerDay, p.Name)
	return expectOne(res, err, "pipeline "+p.Name)
}

// GetPipeline returns one pipeline.
func (s *Store) GetPipeline(ctx context.Context, name string) (Pipeline, error) {
	p, err := scanPipeline(s.db.QueryRowContext(ctx, `SELECT `+pipelineCols+` FROM pipelines WHERE name=?`, name))
	if errors.Is(err, sql.ErrNoRows) {
		return Pipeline{}, fmt.Errorf("pipeline %q %w", name, ErrNotFound)
	}
	return p, err
}

// ListPipelines returns every pipeline ordered by name.
func (s *Store) ListPipelines(ctx context.Context) ([]Pipeline, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+pipelineCols+` FROM pipelines ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Pipeline
	for rows.Next() {
		p, err := scanPipeline(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// DeletePipeline removes a pipeline. Its runs stay as history.
func (s *Store) DeletePipeline(ctx context.Context, name string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM pipelines WHERE name=?`, name)
	return expectOne(res, err, "pipeline "+name)
}

// ---- runs ----

// Run is one execution of a pipeline, pinned to the spec it was created from.
type Run struct {
	ID              int64
	Pipeline        string
	Trigger         string
	SpecYAML        []byte
	SpecHash        string
	SourceDir       string
	State           string
	HaltStage       string
	HaltReason      string
	CancelRequested bool
	CreatedAt       time.Time
	FinishedAt      *time.Time
	// EventID is the events row that started this run (0 if none).
	EventID int64
	// FilesDeletedAt is when the run's directory and payload were deleted
	// (retention); such a run can no longer be resumed.
	FilesDeletedAt *time.Time
	// LimitedUntil is set on a run that a provider's usage limit skipped, or
	// one of whose stages it ended: the limit lasts until then. A resumed run
	// keeps it until it ends again, and then only if it is still in force.
	LimitedUntil *time.Time
}

// RunStage is the state of one stage within a run.
type RunStage struct {
	RunID    int64
	StageID  string
	Position int
	State    string
	Attempts int
	// RetryBase is Attempts at the last resume; the retry budget counts
	// attempts after it.
	RetryBase  int
	Summary    string
	NeedsJSON  string
	StartedAt  *time.Time
	FinishedAt *time.Time
	// LimitedUntil is set while a stage waits out a usage limit or a
	// deferred attempt (pending), and on a stage a usage limit skipped.
	LimitedUntil *time.Time
	// LimitWaits counts the usage limits the stage waited out since it was
	// created or last resumed; it gets one such wait.
	LimitWaits int
	// Forced marks a stage resume --from named: it runs even if an upstream
	// stage said it is not needed (#70). The engine decides what a resume
	// keeps (see Engine.Resume).
	Forced bool
}

// Attempt is one execution of one stage.
type Attempt struct {
	RunID        int64
	StageID      string
	Attempt      int
	State        string
	ExitCode     *int
	Cost         float64
	InputTokens  int64
	OutputTokens int64
	LogPath      string
	// Resource names what the attempt started outside this process (a
	// process group or a sandbox), so recovery can stop it after a crash.
	Resource string
	Summary  string
	// NeedsJSON is the JSON list a blocked attempt says it needs.
	NeedsJSON string
	// SkipJSON is the JSON list of downstream stages a succeeded attempt
	// says are not needed (#70).
	SkipJSON string
	// UsageJSON is an agent attempt's stage.Usage, or "" when nothing was
	// recorded.
	UsageJSON  string
	StartedAt  time.Time
	FinishedAt *time.Time
	// LimitedUntil is when a limited attempt's usage limit ends, or when a
	// deferred attempt's stage may try again.
	LimitedUntil *time.Time
}

const runCols = `id, pipeline, trigger, spec_yaml, spec_hash, source_dir, state, halt_stage, halt_reason, cancel_requested, created_at, finished_at, COALESCE(event_id, 0), files_deleted_at, limited_until`

func scanRun(row interface{ Scan(...any) error }) (Run, error) {
	var r Run
	var created string
	var finished, deleted, limited sql.NullString
	if err := row.Scan(&r.ID, &r.Pipeline, &r.Trigger, &r.SpecYAML, &r.SpecHash, &r.SourceDir, &r.State,
		&r.HaltStage, &r.HaltReason, &r.CancelRequested, &created, &finished, &r.EventID, &deleted, &limited); err != nil {
		return Run{}, err
	}
	var err error
	if r.CreatedAt, err = parseTime(created); err != nil {
		return Run{}, err
	}
	if r.FinishedAt, err = parseTimePtr(finished); err != nil {
		return Run{}, err
	}
	if r.FilesDeletedAt, err = parseTimePtr(deleted); err != nil {
		return Run{}, err
	}
	if r.LimitedUntil, err = parseTimePtr(limited); err != nil {
		return Run{}, err
	}
	return r, nil
}

// DueSlot is the scheduled slot a run or skip consumes, as the scheduler
// read it: Due is the next due time it saw, Next the one after.
type DueSlot struct {
	Due  time.Time
	Next time.Time
}

// registered matches the pipelines row only while it is enabled and still
// registered with the spec and source directory a run was built from, so a
// run never starts from a replaced or disabled registration. Every admission
// path uses it (with registeredArgs), so registration identity has one
// definition.
const registered = `name=? AND enabled AND spec_hash=? AND source_dir=?`

func registeredArgs(r Run) []any { return []any{r.Pipeline, r.SpecHash, r.SourceDir} }

// TriggerSchedule is the trigger of a run a schedule slot starts or skips.
const TriggerSchedule = "schedule"

// consumeSlot moves the pipeline's next due time from slot.Due to
// slot.Next, but only while the pipeline is still registered as r was built
// from (see registered) and still due at slot.Due; otherwise it fails with
// ErrStale.
func consumeSlot(ctx context.Context, tx *sql.Tx, r Run, slot DueSlot) error {
	args := append([]any{fmtTime(slot.Next)}, registeredArgs(r)...)
	res, err := tx.ExecContext(ctx, `UPDATE pipelines SET next_due_at=? WHERE `+registered+` AND next_due_at=?`,
		append(args, fmtTime(slot.Due))...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		if err != nil {
			return err
		}
		return fmt.Errorf("pipeline %q slot due %s: %w", r.Pipeline, fmtTime(slot.Due), ErrStale)
	}
	return nil
}

// checkRegistration fails with ErrStale unless the pipeline is still
// registered as r was built from (see registered).
func checkRegistration(ctx context.Context, tx *sql.Tx, r Run) error {
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pipelines WHERE `+registered, registeredArgs(r)...).Scan(&n); err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("pipeline %q: %w", r.Pipeline, ErrStale)
	}
	return nil
}

// CreateRun inserts a running non-scheduled run and one pending row per
// stage, atomically. It fails with ErrActiveRun if the pipeline has no free
// run slot (see takeRunSlot). Scheduled runs go through CreateScheduledRun.
func (s *Store) CreateRun(ctx context.Context, r Run, stageIDs []string) (int64, error) {
	if r.Trigger == TriggerSchedule {
		return 0, errors.New("a scheduled run needs its slot: use CreateScheduledRun")
	}
	return s.createRun(ctx, r, stageIDs, nil)
}

// CreateScheduledRun is CreateRun for the schedule slot it consumes in the
// same transaction (ErrStale if the pipeline changed), so a slot is consumed
// only by a run it starts. The run's trigger is always TriggerSchedule.
func (s *Store) CreateScheduledRun(ctx context.Context, r Run, stageIDs []string, slot DueSlot) (int64, error) {
	r.Trigger = TriggerSchedule
	return s.createRun(ctx, r, stageIDs, &slot)
}

func (s *Store) createRun(ctx context.Context, r Run, stageIDs []string, slot *DueSlot) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if slot != nil {
		if err := consumeSlot(ctx, tx, r, *slot); err != nil {
			return 0, err
		}
	}
	if err := takeRunSlot(ctx, tx, r.Pipeline, r.Trigger, r.CreatedAt); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO runs (pipeline, trigger, spec_yaml, spec_hash, source_dir, state, created_at) VALUES (?,?,?,?,?,?,?)`,
		r.Pipeline, r.Trigger, r.SpecYAML, r.SpecHash, r.SourceDir, RunRunning, fmtTime(r.CreatedAt))
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	for i, sid := range stageIDs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO run_stages (run_id, stage_id, position, state) VALUES (?,?,?,?)`, id, sid, i, StagePending); err != nil {
			return 0, err
		}
	}
	return id, tx.Commit()
}

// takeRunSlot admits one more start of the pipeline, a new run or a resume,
// and counts it for the day of at. It fails with ErrActiveRun when the
// pipeline already has its max_running running runs, when a scheduled run
// would join another running scheduled run (schedules coalesce), or when the
// UTC day already has its max_runs_per_day starts. The limits are read here,
// in the caller's transaction, so a replaced spec applies at once; a run
// whose pipeline is gone gets one slot. Transactions take the write lock at
// BEGIN (_txlock=immediate), so nothing changes before the caller's write,
// and a caller that rolls back uncounts the start.
func takeRunSlot(ctx context.Context, tx *sql.Tx, pipeline, trigger string, at time.Time) error {
	limit, perDay := 1, 0
	if err := tx.QueryRowContext(ctx, `SELECT max_running, max_runs_per_day FROM pipelines WHERE name=?`, pipeline).Scan(&limit, &perDay); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	limit = max(limit, 1)
	var running, scheduled int
	if err := tx.QueryRowContext(ctx, runSlotsQuery, TriggerSchedule, pipeline, RunRunning).Scan(&running, &scheduled); err != nil {
		return err
	}
	if running >= limit {
		return fmt.Errorf("pipeline %q is at max_running %d (%d running): %w", pipeline, limit, running, ErrActiveRun)
	}
	if trigger == TriggerSchedule && scheduled > 0 {
		return fmt.Errorf("pipeline %q already has a running scheduled run, and schedules do not overlap: %w", pipeline, ErrActiveRun)
	}
	var starts int
	if err := tx.QueryRowContext(ctx, `INSERT INTO run_starts (pipeline, day, starts) VALUES (?,?,1)
		ON CONFLICT (pipeline, day) DO UPDATE SET starts=starts+1 RETURNING starts`, pipeline, utcDay(at)).Scan(&starts); err != nil {
		return err
	}
	if perDay > 0 && starts > perDay {
		return fmt.Errorf("pipeline %q has used its max_runs_per_day %d; the next run can start at 00:00 UTC: %w", pipeline, perDay, ErrActiveRun)
	}
	return nil
}

func utcDay(at time.Time) string { return at.UTC().Format(time.DateOnly) }

// StartsOn is how many times the pipeline started or resumed a run on the
// UTC day of at.
func (s *Store) StartsOn(ctx context.Context, pipeline string, at time.Time) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(starts), 0) FROM run_starts WHERE pipeline=? AND day=?`, pipeline, utcDay(at)).Scan(&n)
	return n, err
}

// UsageLimitReason is the halt reason of a run a usage limit skipped.
func UsageLimitReason(until time.Time) string {
	return "usage limit until " + until.UTC().Format(time.RFC3339)
}

// CreateSkippedRun records a scheduled slot that a usage limit skips before
// it starts, and consumes the slot, in one transaction: the run and every
// stage are skipped at once, and a slot is never recorded twice (nor from a
// pipeline that changed meanwhile: ErrStale). It never exists as running,
// so it never takes one of the pipeline's running-run slots. Its trigger is
// always TriggerSchedule.
func (s *Store) CreateSkippedRun(ctx context.Context, r Run, stageIDs []string, until time.Time, slot DueSlot) (int64, error) {
	r.Trigger = TriggerSchedule
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err := consumeSlot(ctx, tx, r, slot); err != nil {
		return 0, err
	}
	reason := UsageLimitReason(until)
	at := fmtTime(r.CreatedAt)
	res, err := tx.ExecContext(ctx, `INSERT INTO runs (pipeline, trigger, spec_yaml, spec_hash, source_dir, state, halt_reason, limited_until, created_at, finished_at)
		VALUES (?,?,?,?,?,?,?,?,?,?)`,
		r.Pipeline, r.Trigger, r.SpecYAML, r.SpecHash, r.SourceDir, RunSkipped, reason, fmtLimitTime(until), at, at)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	for i, sid := range stageIDs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO run_stages (run_id, stage_id, position, state, summary, finished_at) VALUES (?,?,?,?,?,?)`,
			id, sid, i, StageSkipped, "not run: "+reason, at); err != nil {
			return 0, err
		}
	}
	return id, tx.Commit()
}

// GetRun returns one run.
func (s *Store) GetRun(ctx context.Context, id int64) (Run, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, `SELECT `+runCols+` FROM runs WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, fmt.Errorf("run %d %w", id, ErrNotFound)
	}
	return r, err
}

func (s *Store) queryRuns(ctx context.Context, where string, args ...any) ([]Run, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+runCols+` FROM runs `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ActiveRuns returns the running runs of pipeline ("" for every pipeline),
// oldest first.
func (s *Store) ActiveRuns(ctx context.Context, pipeline string) ([]Run, error) {
	if pipeline == "" {
		return s.queryRuns(ctx, `WHERE state=? ORDER BY id`, RunRunning)
	}
	return s.queryRuns(ctx, `WHERE state=? AND pipeline=? ORDER BY id`, RunRunning, pipeline)
}

// ListRuns returns a pipeline's runs, newest first.
func (s *Store) ListRuns(ctx context.Context, pipeline string, limit int) ([]Run, error) {
	if limit <= 0 {
		limit = 20
	}
	return s.queryRuns(ctx, `WHERE pipeline=? ORDER BY id DESC LIMIT ?`, pipeline, limit)
}

// LastRun returns the newest run of a pipeline, if any.
func (s *Store) LastRun(ctx context.Context, pipeline string) (*Run, error) {
	runs, err := s.ListRuns(ctx, pipeline, 1)
	if err != nil || len(runs) == 0 {
		return nil, err
	}
	return &runs[0], nil
}

// HasActiveRun reports whether the pipeline has a running run.
func (s *Store) HasActiveRun(ctx context.Context, pipeline string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM runs WHERE pipeline=? AND state=? LIMIT 1`, pipeline, RunRunning).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// ActiveRunIDs are the ids of the pipeline's running runs, oldest first. A
// resumed run keeps its id, so the order is not start order.
func (s *Store) ActiveRunIDs(ctx context.Context, pipeline string) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM runs WHERE pipeline=? AND state=? ORDER BY id`, pipeline, RunRunning)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []int64{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// runSlotsQuery counts a pipeline's running runs and its running scheduled
// runs.
const runSlotsQuery = `SELECT COUNT(*), COALESCE(SUM(trigger=?), 0) FROM runs WHERE pipeline=? AND state=?`

// RunSlots counts the pipeline's running runs, and how many of them a
// schedule started.
func (s *Store) RunSlots(ctx context.Context, pipeline string) (running, scheduled int, err error) {
	err = s.db.QueryRowContext(ctx, runSlotsQuery, TriggerSchedule, pipeline, RunRunning).Scan(&running, &scheduled)
	return running, scheduled, err
}

// FinishRun records a run's terminal state. until is when the usage limit
// that ended a stage of it lasts to, or nil: the pipeline's slots before then
// are skipped. A later limit the run has from before a resume stays if it is
// still in force.
func (s *Store) FinishRun(ctx context.Context, id int64, state, haltStage, haltReason string, until *time.Time, at time.Time) error {
	over := fmtLimitTime(at) // an older limit up to here says nothing any more
	if until != nil && until.After(at) {
		over = fmtLimitTime(*until)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE runs SET state=?, halt_stage=?, halt_reason=?, limited_until=CASE WHEN limited_until > ? THEN limited_until ELSE ? END, finished_at=? WHERE id=? AND state=?`,
		state, haltStage, haltReason, over, fmtLimitTimePtr(until), fmtTime(at), id, RunRunning)
	return expectOne(res, err, fmt.Sprintf("running run %d", id))
}

// PipelineLimitedUntil is the latest usage limit end recorded on any of the
// pipeline's runs, or nil. limited_until is fixed-width UTC text, so the
// index's order is the time order.
func (s *Store) PipelineLimitedUntil(ctx context.Context, pipeline string) (*time.Time, error) {
	var ns sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT limited_until FROM runs WHERE pipeline=? AND limited_until IS NOT NULL ORDER BY limited_until DESC LIMIT 1`, pipeline).Scan(&ns)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return parseTimePtr(ns)
}

// RequestCancel flags a running run for cancellation. The executing process
// stops its stages; if none is executing, the next one to take the lock does.
func (s *Store) RequestCancel(ctx context.Context, id int64) error {
	res, err := s.db.ExecContext(ctx, `UPDATE runs SET cancel_requested=1 WHERE id=? AND state=?`, id, RunRunning)
	return expectOne(res, err, fmt.Sprintf("running run %d", id))
}

// StageReset is one stage ResumeRun sets back to pending, and whether it is
// forced afterwards.
type StageReset struct {
	StageID string
	Forced  bool
}

// ResumeRun moves a parked run back to running and resets the given stages to
// pending, in one transaction. finished is the run's FinishedAt as the caller
// read it before choosing the resets: if the run was resumed and ended again
// since, they are out of date and ResumeRun fails. It fails with ErrActiveRun
// if the pipeline has no free run slot at the given time (see takeRunSlot).
func (s *Store) ResumeRun(ctx context.Context, id int64, finished *time.Time, resets []StageReset, at time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var pipeline, trigger, state string
	var deleted, ended sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT pipeline, trigger, state, files_deleted_at, finished_at FROM runs WHERE id=?`, id).Scan(&pipeline, &trigger, &state, &deleted, &ended); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("run %d %w", id, ErrNotFound)
		}
		return err
	}
	switch state {
	case RunBlocked, RunFailed, RunCancelled:
	case RunSkipped:
		return fmt.Errorf("run %d: %w", id, ErrSkippedRun)
	default:
		return fmt.Errorf("run %d is %s; only a blocked, failed or cancelled run can be resumed", id, state)
	}
	if deleted.Valid {
		return fmt.Errorf("run %d cannot be resumed: its files and payload were deleted at %s", id, deleted.String)
	}
	now, err := parseTimePtr(ended)
	if err != nil {
		return err
	}
	if (now == nil) != (finished == nil) || now != nil && !now.Equal(*finished) {
		return fmt.Errorf("run %d has changed since it was read; look at it and resume again", id)
	}
	if err := takeRunSlot(ctx, tx, pipeline, trigger, at); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET state=?, halt_stage='', halt_reason='', cancel_requested=0, finished_at=NULL WHERE id=?`, RunRunning, id); err != nil {
		return err
	}
	for _, r := range resets {
		if _, err := tx.ExecContext(ctx, `UPDATE run_stages SET state=?, retry_base=attempts, limit_waits=0, summary='', needs_json='', finished_at=NULL, limited_until=NULL, forced=? WHERE run_id=? AND stage_id=?`,
			StagePending, r.Forced, id, r.StageID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ---- stages ----

const stageCols = `run_id, stage_id, position, state, attempts, retry_base, limit_waits, summary, needs_json, started_at, finished_at, limited_until, forced`

// ListStages returns a run's stages in spec order.
func (s *Store) ListStages(ctx context.Context, runID int64) ([]RunStage, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+stageCols+` FROM run_stages WHERE run_id=? ORDER BY position`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RunStage
	for rows.Next() {
		var st RunStage
		var started, finished, limited sql.NullString
		if err := rows.Scan(&st.RunID, &st.StageID, &st.Position, &st.State, &st.Attempts, &st.RetryBase, &st.LimitWaits, &st.Summary, &st.NeedsJSON, &started, &finished, &limited, &st.Forced); err != nil {
			return nil, err
		}
		if st.StartedAt, err = parseTimePtr(started); err != nil {
			return nil, err
		}
		if st.FinishedAt, err = parseTimePtr(finished); err != nil {
			return nil, err
		}
		if st.LimitedUntil, err = parseTimePtr(limited); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// UpdateStage writes a stage row, including its retry base and limit waits
// (a usage-limit wait moves both) and LimitedUntil.
func (s *Store) UpdateStage(ctx context.Context, st RunStage) error {
	res, err := s.db.ExecContext(ctx, `UPDATE run_stages SET state=?, attempts=?, retry_base=?, limit_waits=?, summary=?, needs_json=?, started_at=?, finished_at=?, limited_until=? WHERE run_id=? AND stage_id=?`,
		st.State, st.Attempts, st.RetryBase, st.LimitWaits, st.Summary, st.NeedsJSON, fmtTimePtr(st.StartedAt), fmtTimePtr(st.FinishedAt), fmtLimitTimePtr(st.LimitedUntil), st.RunID, st.StageID)
	return expectOne(res, err, fmt.Sprintf("stage %d/%s", st.RunID, st.StageID))
}

// ---- attempts ----

const attemptCols = `run_id, stage_id, attempt, state, exit_code, cost, input_tokens, output_tokens, log_path, resource, summary, needs_json, skip_json, usage_json, started_at, finished_at, limited_until`

func (s *Store) queryAttempts(ctx context.Context, where string, args ...any) ([]Attempt, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+attemptCols+` FROM stage_attempts `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Attempt
	for rows.Next() {
		var a Attempt
		var exit sql.NullInt64
		var started string
		var finished, limited sql.NullString
		if err := rows.Scan(&a.RunID, &a.StageID, &a.Attempt, &a.State, &exit, &a.Cost, &a.InputTokens, &a.OutputTokens,
			&a.LogPath, &a.Resource, &a.Summary, &a.NeedsJSON, &a.SkipJSON, &a.UsageJSON, &started, &finished, &limited); err != nil {
			return nil, err
		}
		if exit.Valid {
			v := int(exit.Int64)
			a.ExitCode = &v
		}
		if a.StartedAt, err = parseTime(started); err != nil {
			return nil, err
		}
		if a.FinishedAt, err = parseTimePtr(finished); err != nil {
			return nil, err
		}
		if a.LimitedUntil, err = parseTimePtr(limited); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// StartAttempt records a new running attempt and moves its stage to running,
// atomically.
func (s *Store) StartAttempt(ctx context.Context, st RunStage, a Attempt) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO stage_attempts (run_id, stage_id, attempt, state, log_path, started_at) VALUES (?,?,?,?,?,?)`,
		a.RunID, a.StageID, a.Attempt, AttemptRunning, a.LogPath, fmtTime(a.StartedAt)); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE run_stages SET state=?, attempts=?, summary='', needs_json='', started_at=?, finished_at=NULL, limited_until=NULL WHERE run_id=? AND stage_id=?`,
		StageRunning, st.Attempts, fmtTimePtr(st.StartedAt), st.RunID, st.StageID)
	if err := expectOne(res, err, "stage "+st.StageID); err != nil {
		return err
	}
	return tx.Commit()
}

// TrackResource records what an attempt starts outside the runner (a process
// group, a sandbox) on the attempt row and as a pending cleanup, atomically.
// The pending cleanup stays until ReleaseResource.
func (s *Store) TrackResource(ctx context.Context, runID int64, stageID string, attempt int, resource string, at time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE stage_attempts SET resource=? WHERE run_id=? AND stage_id=? AND attempt=?`, resource, runID, stageID, attempt)
	if err := expectOne(res, err, "attempt"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO pending_cleanups (resource, run_id, stage_id, attempt, recorded_at) VALUES (?,?,?,?,?)
		ON CONFLICT(resource) DO NOTHING`, resource, runID, stageID, attempt, fmtTime(at)); err != nil {
		return err
	}
	return tx.Commit()
}

// ReleaseResource forgets a pending cleanup.
func (s *Store) ReleaseResource(ctx context.Context, resource string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM pending_cleanups WHERE resource=?`, resource)
	return err
}

// PendingCleanup is a resource not yet confirmed gone.
type PendingCleanup struct {
	Resource   string
	RunID      int64
	StageID    string
	Attempt    int
	RecordedAt time.Time
	Tries      int
	LastError  string
}

// PendingCleanups lists resources not yet confirmed gone, oldest first.
func (s *Store) PendingCleanups(ctx context.Context) ([]PendingCleanup, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT resource, run_id, stage_id, attempt, recorded_at, tries, last_error FROM pending_cleanups ORDER BY recorded_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PendingCleanup
	for rows.Next() {
		var p PendingCleanup
		var at string
		if err := rows.Scan(&p.Resource, &p.RunID, &p.StageID, &p.Attempt, &at, &p.Tries, &p.LastError); err != nil {
			return nil, err
		}
		if p.RecordedAt, err = parseTime(at); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// NoteCleanupFailure records a failed cleanup try.
func (s *Store) NoteCleanupFailure(ctx context.Context, resource, msg string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE pending_cleanups SET tries=tries+1, last_error=? WHERE resource=?`, msg, resource)
	return err
}

// FinishAttempt records an attempt's outcome. It only changes a running
// attempt, so a late writer cannot overwrite a recovered one.
func (s *Store) FinishAttempt(ctx context.Context, a Attempt) error {
	var exit any
	if a.ExitCode != nil {
		exit = *a.ExitCode
	}
	res, err := s.db.ExecContext(ctx, `UPDATE stage_attempts SET state=?, exit_code=?, cost=?, input_tokens=?, output_tokens=?, summary=?, needs_json=?, skip_json=?, usage_json=?, finished_at=?, limited_until=?
		WHERE run_id=? AND stage_id=? AND attempt=? AND state=?`,
		a.State, exit, a.Cost, a.InputTokens, a.OutputTokens, a.Summary, a.NeedsJSON, a.SkipJSON, a.UsageJSON, fmtTimePtr(a.FinishedAt), fmtLimitTimePtr(a.LimitedUntil), a.RunID, a.StageID, a.Attempt, AttemptRunning)
	return expectOne(res, err, fmt.Sprintf("running attempt %d/%s/%d", a.RunID, a.StageID, a.Attempt))
}

// ListAttempts returns a run's attempts ordered by stage position and attempt.
func (s *Store) ListAttempts(ctx context.Context, runID int64) ([]Attempt, error) {
	return s.queryAttempts(ctx, `WHERE run_id=? ORDER BY stage_id, attempt`, runID)
}

// RunningAttempts returns every attempt still marked running.
func (s *Store) RunningAttempts(ctx context.Context) ([]Attempt, error) {
	return s.queryAttempts(ctx, `WHERE state=? ORDER BY run_id, stage_id, attempt`, AttemptRunning)
}

// RunCost sums the cost and tokens of a run's attempts.
func (s *Store) RunCost(ctx context.Context, runID int64) (cost float64, in, out int64, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(cost),0), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0) FROM stage_attempts WHERE run_id=?`, runID).
		Scan(&cost, &in, &out)
	return cost, in, out, err
}

// FailedStageIDs returns a run's failed stages in spec order.
func (s *Store) FailedStageIDs(ctx context.Context, runID int64) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT stage_id FROM run_stages WHERE run_id=? AND state=? ORDER BY position`, runID, StageFailed)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func expectOne(res sql.Result, err error, what string) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%s %w", what, ErrNotFound)
	}
	return nil
}
