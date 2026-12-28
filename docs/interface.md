# jobs — Developer Interface (v0.1, locked)

> Status: **locked by epistemer on 2026-12-11** (neozp D18), with §11's
> eight points at their defaults. Drafted on 2026-12-02 from the design brief
> ([brief.md](brief.md) §§4–10, revised to epistemer's answers of Q1–Q14 the
> same day) and the spikes ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md),
> [ADR 0002](adr/0002-spike-s5-pgx-claim.md)). epistemer locked it (roadmap
> M0.4). A change now needs an amendment, recorded in §12. §11 lists the points
> the brief and the ADRs left open, each settled at its default.
>
> Vocabulary (brief §0.1): a **task** is a plain Go func registered by name; a
> **job** is the stored record naming which tasks to run, when, and with what;
> a **run** is one execution of a job's tasks; a **phase** is where a job is,
> and `Done`, `Failed`, `Cancelled` and `Expired` are its **finished** phases.

## 1. Modules and packages

| Module | Package | What | Depends on |
|---|---|---|---|
| `github.com/epistemer/jobs` | `jobs` | `Job`, `Schedule`, `Task`, `Run`, `Jobs` (registry, runner, `Schedule`, `Cancel`, `Get`, `List`), `Store` and `Scope`, `Recorder`, errors, labels (§4–§6, §9) | `errors`, `i18n` |
| | `jobs/jobstest` | `Clock`, an in-memory `Store`, `RunDue`, `Assert*` helpers, `RunTwice` (§7) | |
| | `jobs/storetest` | the conformance suite every `Store` runs (§5.3) | |
| `github.com/epistemer/jobs/pgx` | `pgx` | the PostgreSQL store, first and v0.1: the shared transaction, `Tx`, `Enqueue`, the shipped SQL (§5.1) | `jobs`, `pgx/v5` |
| `github.com/epistemer/jobs/jobsschema` | `jobsschema` | the cfgx fragment for `jobs` (§8) | `jobs`, `cfgx/dsl` |
| `github.com/epistemer/jobs/bolt` | `bolt` | the embedded single-process store, **v0.2** (§5.2) | `jobs`, `bbolt` |

The root module imports no database driver, no `cfgx` and no `bbolt`; a store
is a nested module so an app takes only the one it uses. **No neozp package
other than messages (v0.5, through its own amendment) imports jobs**; auth, cfgx
and i18n expose plain methods that an app registers as tasks (D16).

## 2. Guarantees

1. **At least once, in one process at a time.** A run happens at or after its
   time; a crash, a lost lease or an error runs it again; two runners never
   hold one job's lease at once, on any store (the conformance suite).
2. **A stable idempotency key per run.** `Run.IdempotencyKey` is
   `<name>/<key>/<run id>`: the same for every attempt of one run, in every
   process, new for each run, at most 229 bytes. Anything outside the app's
   database that mustn't happen twice is given it.
3. **On a store with transactions (`pgx`), a run's database effects and its
   outcome commit together or not at all.** Every task of a run is handed the
   run's transaction; a failed task rolls them all back; a run whose lease was
   taken over cannot commit them (D17, D18). Effects outside the database are
   not covered: the key is.
4. **A lease and a claim token.** A runner renews the lease itself while the
   tasks run (there is no `Extend` to call). A renewal or an outcome with a
   stale token fails with `ErrLeaseLost`; the tasks' context is cancelled as
   soon as the runner learns the lease is lost, and the outcome is dropped. A
   task may keep running for up to `lease/3` after another process took over
   (the key is the answer outside the database).
5. **Attempts are counted at claim.** A job found with its attempts at the
   maximum is failed, not run: a task that kills the process cannot loop for ever.
6. **Retry with backoff, then stop.** 30 s doubling to `jobs.retry.max_backoff`
   with equal jitter; a `RetryAfter` sets a minimum; `Permanent` stops at once;
   the last error is kept.
7. **An `Every` job survives a failed run.** A run that fails for good fails
   that run, not the schedule; `Cancel` ends a schedule.
8. **One run of a job at a time.** `Schedule` of a running job is refused
   (`ErrRunning`); an `Every` job never overlaps itself.
9. **Clean shutdown.** `Run` returns after the running tasks return, or after
   `jobs.shutdown_timeout`. The outcome is written with a fresh bounded
   context. A run cut off by shutdown goes back to `Queued`, available now,
   its attempt not counted.
10. **The store owns the clock.** No runner compares two clocks; a database
    store asks the database.
11. **No payload in logs or events.** Operational logs (`log/slog`) name the
    job's name, key, run id, phase and attempt; never the payload. A `Recorder`
    event carries a reason kind, not text. A failed attempt's error text is in
    `State.LastError` for an activity page that staff read; a task must not put
    a secret in an error.

## 3. Decisions

Marked **epistemer** where epistemer decided, **(Claude)** where Claude settled
it while drafting. The brief's §3 numbering holds.

| # | Decision | By |
|---|---|---|
| D1 | A job is identified by `(name, key)`; scheduling the pair again moves it | (Claude) |
| D2 | At-least-once with an idempotency key; never exactly-once | epistemer (Q2) |
| D3 | A job runs one or more tasks, each `func(ctx, Run) error`; `Permanent`, `RetryAfter` | epistemer (Q1) |
| D4 | v0.1: `At(t)` and `Every(d)`; a `Schedule` is a persisted sealed value; cron in v0.2 | epistemer (Q4) |
| D5 | `pgx` first; bolt in v0.2; one conformance suite; an in-memory store for tests | epistemer (Q1) |
| D6 | One run of a job at a time; `ErrRunning` | epistemer (Q13) |
| D7–D10 | slog; config through getters and a nested schema module; protobuf for bbolt records; every user-visible text an i18n key | epistemer (standing) |
| D11 | The test clock and `RunDue` are public (`jobstest`) | (Claude) |
| D12 | A runner claims only the names it handles | (Claude) |
| D14 | Claim token, `ErrLeaseLost`, runner-owned heartbeat | (Claude), review 0001 |
| D15 | A run id, kept across attempts and takeovers; the key is built on it | epistemer (Q11) |
| D16 | jobs is the engine; messages depends on it; no other neozp package does | epistemer |
| D17 | The tasks of a run share one transaction on a store that has them; the core stays database-agnostic | epistemer (Q1) |
| D18 | Tasks run in order; the first error fails the run; on `pgx` all effects roll back | epistemer (Q1) |
| D19 | `Every`'s timing is an option per schedule; the default is `jobs.schedule.every`, itself `anchored` | epistemer (Q3) |

## 4. `jobs` — the model

```go
package jobs // import "github.com/epistemer/jobs"

// Phase is where a job is. Queued and Running are live; Done, Failed,
// Cancelled and Expired are finished.
type Phase int

const (
	Queued Phase = iota + 1
	Running
	Done      // every task of the run returned nil (an Every job is Queued again)
	Failed    // attempts exhausted, or Permanent
	Cancelled
	Expired   // Job.NotAfter passed before the run started
)

func (p Phase) Finished() bool
func (p Phase) String() string       // "queued", "running", "done", "failed", "cancelled", "expired"
func PhaseLabel(p Phase) i18n.Ter    // key "jobs.phase.<string>" (§9)

// Timing says when an Every job's next run is due.
type Timing int

const (
	Anchored    Timing = iota + 1 // first + k·d, the first multiple after now; no catch-up (default)
	AfterStart                    // d after this run started
	AfterFinish                   // d after this run finished
)

func (t Timing) String() string                  // "anchored", "after_start", "after_finish"
func (t Timing) MarshalText() ([]byte, error)    // and UnmarshalText, for cfgx
func (t *Timing) UnmarshalText(b []byte) error

// Job is the stored record of one scheduled piece of work.
// Name is [a-zA-Z0-9._:-], 1–64 bytes; Key the same, 1–128 bytes.
type Job struct {
	Name, Key   string
	Schedule    Schedule
	Payload     []byte        // opaque, at most 4 KiB (ErrPayloadTooLarge)
	MaxAttempts int           // attempts of a run, the first included; 0: JobsMaxAttempts()
	Timeout     time.Duration // 0: none; the tasks' context ends at it
	NotAfter    time.Time     // zero: none; an unstarted job past it is Expired
}

// Schedule is a value the store persists. It is sealed: only At and Every
// make one (cron joins in v0.2).
type Schedule struct{ /* unexported */ }

func At(t time.Time) Schedule                          // once; a time in the past runs at once
func Every(d time.Duration, o ...EveryOption) Schedule // d > 0, else Jobs.Schedule returns ErrInvalid

type EveryOption func(*everyConfig)

func Timed(t Timing) EveryOption        // overrides jobs.schedule.every for this schedule
func Starting(t time.Time) EveryOption  // the first run and the anchor; default: the Schedule call

// For store authors (§5): read a schedule, rebuild one, compute its next run.
type ScheduleKind int

const (KindAt ScheduleKind = iota + 1; KindEvery)

func (s Schedule) Kind() ScheduleKind
func (s Schedule) At() time.Time          // KindAt: the time; KindEvery: the first run (the anchor)
func (s Schedule) Interval() time.Duration
func (s Schedule) Timing() Timing         // KindEvery; never zero once resolved (§8)
func (s Schedule) Next(anchor, started, finished time.Time) (time.Time, bool) // the next run after this one; false for At
func (s Schedule) MarshalBinary() ([]byte, error)    // protobuf; UnmarshalBinary reads it back
func (s *Schedule) UnmarshalBinary(b []byte) error
func RestoreSchedule(k ScheduleKind, at time.Time, every time.Duration, t Timing) (Schedule, error)

// Run is what a task gets: one execution of the job's tasks.
type Run struct {
	Job
	ID          string    // 128 bits, hex; made with the run, kept across attempts and takeovers
	Attempt     int       // 1 for the first attempt of this run
	Task        int       // 1-based index of this task within the run
	ScheduledAt time.Time // when this run was due; never changes across attempts
	// IdempotencyKey is "<name>/<key>/<run id>" (§2.2).
	IdempotencyKey string
}

// Task is plain Go. On a store with transactions its ctx carries the run's
// transaction (pgx.Tx(ctx)); on any store it ends when the lease is lost, the
// Timeout passes, the job is cancelled or Run's ctx ends.
type Task func(ctx context.Context, r Run) error

func Permanent(err error) error                    // stop retrying this run
func RetryAfter(d time.Duration, err error) error  // retry no sooner than d (the later of d and the backoff)
func IsPermanent(err error) bool

// Jobs is the registry, the runner and the app's handle on the store.
type Jobs struct{ /* unexported */ }

func New(s Store, cfg Config, opts ...Option) (*Jobs, error)

// Handle registers a job name's tasks, run in order in one run. It panics on a
// duplicate name, an invalid name, no task, or a call after Run or RunDue began.
func (j *Jobs) Handle(name string, task Task, more ...Task)

// Schedule creates the job, or moves it when (name, key) exists and is not
// running (ErrRunning if it is). A name with no registered task is allowed: a
// runner that doesn't handle it never claims it.
func (j *Jobs) Schedule(ctx context.Context, job Job) error

// Cancel withdraws a queued job, or requests the cancellation of a running one
// (its tasks' ctx ends; the outcome is Cancelled and an Every job isn't queued
// again). ErrNotFound if there is no such job.
func (j *Jobs) Cancel(ctx context.Context, name, key string) error

func (j *Jobs) Get(ctx context.Context, name, key string) (State, error)
func (j *Jobs) List(ctx context.Context, f Filter) (page []State, next string, err error)

// Run claims and runs jobs until ctx ends, then waits for the running run up to
// JobsShutdownTimeout(). ErrAlreadyRunning on a second call. ErrShutdownTimeout
// when a run outlived the wait (its lease frees the job).
func (j *Jobs) Run(ctx context.Context) error

// RunDue runs every job that is due now, then returns how many runs it made.
// For tests and one-shot commands; it never sleeps.
func (j *Jobs) RunDue(ctx context.Context) (int, error)

// State is a job as an activity page shows it.
type State struct {
	Name, Key   string
	Phase       Phase
	Schedule    Schedule
	ScheduledAt time.Time // the current or last run's due time
	AvailableAt time.Time // when a retry or takeover may run it; zero when not queued
	Attempts    int       // of the current run
	LastError   string    // the last failed attempt's error text; empty after a Done
	RunID       string
	Finished    time.Time // zero while live
}

type Filter struct {
	Name   string   // exact; empty: all
	Phases []Phase  // empty: all
	Limit  int      // 0: 50; at most 500
	Cursor string   // from a previous List; empty for the first page
}

// Recorder receives an Event on every transition, synchronously, outside any
// store transaction; it must not block. WithRecorder is the option.
type Recorder func(Event)

type Event struct {
	Time    time.Time
	Name    string
	Key     string
	RunID   string
	Phase   Phase
	Attempt int
	Task    int       // the task that failed, 0 otherwise
	Reason  string    // an error kind ("transient", "permanent", "lease_lost", "timeout", "cancelled", "expired", "shutdown"); never the payload
}

type Option func(*options)

func WithRecorder(r Recorder) Option
func WithLogger(l *slog.Logger) Option       // log/slog; nil: slog.Default()
func WithClock(c Clock) Option               // for stores built without one; tests
```

### 4.1 Runner rules

- **Claim.** A runner claims the earliest available `Queued` job whose name it
  handles, or a `Running` one whose lease ended, and in one transaction sets
  `Running`, a lease (`JobsLease()`), a new claim token and `Attempts + 1`. A
  job at its attempt maximum is failed instead (guarantee 5). A job past its
  `NotAfter` is `Expired` instead.
- **Run.** After the claim commits, the runner asks the store for a `Scope`
  (§5), calls the tasks in order with `Scope.Context(ctx)`, and renews the
  lease every `lease/3`. The first error stops the run; a panic is recovered
  and is an error (its stack to the log, its message to `LastError`).
- **Outcome.** All tasks `nil`: `Scope.Commit(Done)`; for `Every`, `Queued`
  at `Schedule.Next`, with a new run id and `Attempts` 0. An error:
  `Scope.Rollback` and `Finish` with `Retry` at `AvailableAt = now +
  max(backoff(attempt), RetryAfter)` until `MaxAttempts`, then `Failed`
  (`Permanent`: `Failed` at once). For `Every`, a run that fails for good
  records `LastError`, emits `Failed`, and queues the next tick.
- **Timeout.** `Job.Timeout` ends the tasks' context; the error that returns
  is an ordinary one (a retry) unless the task makes it `Permanent`.
- **Shutdown.** See guarantee 9; a task that returns `ctx.Err()` because `Run`'s
  context ended is not an attempt.
- **Concurrency.** `JobsConcurrency()` runs in parallel (default 1, read when
  `Run` starts); the tasks of one run are sequential.
- **The wake.** The runner sleeps `Store.Wait` (capped by `JobsPoll()`);
  `Schedule` on the same `Jobs` wakes it; a job written by `pgx.Enqueue` from
  elsewhere is seen at the next poll (v0.1).

## 5. `Store` and `Scope`

A store is built with a `Clock` and owns it: no method takes a `now`.

```go
type Clock interface{ Now() time.Time }

type Store interface {
	// Put creates or moves a job (upsert by name and key). A running job is ErrRunning.
	// A new or moved job gets a new run id. A Schedule whose Timing is zero has
	// already been resolved by Jobs.Schedule. Put returns the stored State.
	Put(ctx context.Context, j Job) (State, error)
	Delete(ctx context.Context, name, key string) error // a queued or finished job; ErrNotFound; ErrRunning
	Get(ctx context.Context, name, key string) (State, error)
	List(ctx context.Context, f Filter) ([]State, string, error)

	// Claim returns the earliest available job among names, or false. It looks
	// before it writes where the store can (P1).
	Claim(ctx context.Context, names []string, lease time.Duration) (Claim, bool, error)
	Renew(ctx context.Context, token string, lease time.Duration) error // ErrLeaseLost on a stale token
	// Begin opens the run's scope after the claim committed (§5.1).
	Begin(ctx context.Context, c Claim) (Scope, error)
	// Finish writes an outcome with no scope: the claim's failure paths, the
	// attempt-exhausted and Expired cases found at claim, and shutdown.
	Finish(ctx context.Context, token string, o Outcome) error // ErrLeaseLost on a stale token

	RequestCancel(ctx context.Context, name, key string) (CancelResult, error)
	Wait(ctx context.Context, names []string) (time.Duration, bool, error) // on the store's clock
	Prune(ctx context.Context, finishedBefore time.Time) (int, error)
}

type Claim struct {
	Run             Run
	Token           string    // an unguessable opaque value, new at every claim
	LeaseEnd        time.Time
	Timeout         time.Duration
	CancelRequested bool // A6
}

// Scope is one run's unit of work. A store with transactions makes the tasks'
// effects and the outcome one commit.
type Scope interface {
	// Context returns ctx carrying what the store's own package reads back (the
	// transaction, for pgx).
	Context(ctx context.Context) context.Context
	// Commit makes the tasks' effects durable together with the outcome, which is
	// Done or an Every run's next tick. ErrLeaseLost (and the effects rolled back)
	// on a stale token.
	Commit(ctx context.Context, o Outcome) error
	// Rollback discards the tasks' effects and writes the outcome (Retry, Failed,
	// Requeue or Cancelled) in a transaction of its own.
	Rollback(ctx context.Context, o Outcome) error
	Transactional() bool
}

type OutcomeKind int

const (OutcomeDone OutcomeKind = iota + 1; OutcomeRetry; OutcomeFailed; OutcomeCancelled; OutcomeRequeue /* shutdown: uncounted */; OutcomeExpired)

type Outcome struct {
	Kind   OutcomeKind
	Err    string        // LastError text (not for Done)
	Reason string        // the Event's Reason
	After  time.Duration // OutcomeRetry: the wait before the next attempt, backoff and RetryAfter combined
	Next   time.Time     // OutcomeDone of an Every job, or OutcomeFailed of one: the next tick; zero for At
}

type CancelResult int

const (CancelledQueued CancelResult = iota + 1; CancelRequested /* running */ )
```

### 5.1 `jobs/pgx` (v0.1)

```go
package pgx // import "github.com/epistemer/jobs/pgx"

// New returns a Store over the app's pool. The caller applies Schema (or the
// files of Migrations) with its own migration tool (neozp D12 R3); New checks
// the schema's version and returns ErrSchema if it is missing or older.
func New(pool *pgxpool.Pool, opts ...Option) (*Store, error)

// Option: WithTestClock() makes the store read jobs_now() with the skew
// jobstest.Clock moves; production leaves it off (the database's now()).
type Option func(*options)

const Schema string                    // the SQL: table jobs, table jobs_clock, function jobs_now(), the partial index
var Migrations fs.FS                   // the same, split into numbered up and down files

// Tx returns the transaction a task of a run is running in. ok is false outside
// a run on this store (and always on a store with no transactions).
func Tx(ctx context.Context) (pgx.Tx, bool)

// Enqueue puts job in the caller's own transaction: the business change and its
// job commit together. The runner sees it at the next poll.
func Enqueue(ctx context.Context, tx pgx.Tx, j jobs.Job) error
```

The claim runs in its own short transaction (`SELECT … WHERE name = ANY($1) AND
phase IN ('queued','running') AND wake_at <= jobs_now() ORDER BY wake_at FOR
UPDATE SKIP LOCKED LIMIT 1`, then an `UPDATE` setting `Running`, `attempts + 1`,
a `gen_random_uuid()` token, the lease) and commits. `Begin` then opens the
run's transaction **on another connection of the pool** without locking the
job's row, so the heartbeat can renew meanwhile. `Commit` writes the outcome
with `UPDATE … WHERE name = $ AND key = $ AND token = $::uuid AND phase =
'running'` in the run's transaction and commits; zero rows is `ErrLeaseLost` and
the transaction rolls back. `Rollback` rolls the run's transaction back and
writes the outcome with `Finish`'s statement.

### 5.2 `jobs/bolt` (v0.2)

Specified in the brief (§5.2): one bucket, one wake-time index, protobuf
records, a file of its own by default, `Enqueue(tx *bbolt.Tx, job)`. Its
`Scope` carries no transaction (`Transactional() == false`).

### 5.3 The conformance suite

```go
package storetest // import "github.com/epistemer/jobs/storetest"

// Run runs the suite against stores made by new, each with the clock it is
// given. A store whose Scope.Transactional() is true also runs RunTx's cases.
func Run(t *testing.T, new func(t *testing.T, c *jobstest.Clock) jobs.Store)
```

Cases: schedule, move, withdraw; claim exclusivity (four runners, forty jobs,
each once); lease takeover and a stale token refused for `Renew`, `Finish` and
`Commit`; attempts counted at claim and a poison job failed; shutdown requeue
uncounted; `Every` across an outage (the anchor grid kept, one run); an
`Expired` job; outcome after a cancelled context; paging and `Prune`. The
transactional cases: tasks' writes and the outcome commit together; a stale
token rolls the writes back; a rollback keeps none of them and records the
outcome.

## 6. Retries, `RetryAfter` and messages

`RetryAfter(d, err)` lets a provider's `Retry-After` set the minimum wait. A
messages `deliver` task returns `Permanent` for a refusal, `RetryAfter` for a
rate limit and a plain error otherwise. `Job.NotAfter` is messages' deadline
for a message useless late (`Expired`, not `Failed`); `MaxAttempts` is its
`retry.attempts`. These are the only places messages' needs shaped the model.

## 7. `jobs/jobstest`

```go
package jobstest // import "github.com/epistemer/jobs/jobstest"

// Clock is a Clock a test moves. A pgx store built WithTestClock reads it
// through jobs_clock.
type Clock struct{ /* unexported */ }
func NewClock(start time.Time) *Clock
func (c *Clock) Now() time.Time
func (c *Clock) Advance(d time.Duration)

// NewStore returns an in-memory Store (no transactions) that passes the
// conformance suite: for tests of an app or of a package built on jobs.
func NewStore(c *Clock) jobs.Store

func RunDue(t testing.TB, j *jobs.Jobs) int                    // fails the test on error
func AssertRan(t testing.TB, j *jobs.Jobs, name, key string)  // Done, or an Every job Queued after a run
func AssertFailed(t testing.TB, j *jobs.Jobs, name, key string, contains string)
func AssertPhase(t testing.TB, j *jobs.Jobs, name, key string, want jobs.Phase)
// RunTwice runs the job's tasks twice (a second attempt of the same run, as
// after a crash) and reports a difference between the two effects fn reads.
func RunTwice(t testing.TB, j *jobs.Jobs, name, key string, effects func() any)
// Recorder collects Events.
type Recorder struct{ /* unexported */ }
func (r *Recorder) Record(e jobs.Event)
func (r *Recorder) Events() []jobs.Event
```

## 8. Configuration, `jobs/jobsschema`

```go
package jobs

type Config interface {
	JobsConcurrency() int              // read once, when Run starts
	JobsLease() time.Duration
	JobsMaxAttempts() int              // a Job with MaxAttempts 0 takes it
	JobsRetryMaxBackoff() time.Duration
	JobsPoll() time.Duration
	JobsShutdownTimeout() time.Duration
	JobsRetention() time.Duration
	JobsScheduleEvery() Timing          // an Every schedule with no Timed option takes it
}
```

`jobsschema` is a nested module so the root never imports `cfgx/dsl`; its group
is pinned with `GoName "Jobs"`:

| Key | Type & modifiers | Default | Getter |
|---|---|---|---|
| `jobs.concurrency` | `Int`, `Range(1, 64)` | `1` | `JobsConcurrency() int` |
| `jobs.lease` | `Duration`, `Min(10s)` | `5m` | `JobsLease()` |
| `jobs.max_attempts` | `Int`, `Range(1, 20)` | `5` | `JobsMaxAttempts()` |
| `jobs.retry.max_backoff` | `Duration`, `Min(1s)` | `1h` | `JobsRetryMaxBackoff()` |
| `jobs.poll` | `Duration`, `Min(1s)` | `30s` | `JobsPoll()` |
| `jobs.shutdown_timeout` | `Duration`, `Min(1s)` | `30s` | `JobsShutdownTimeout()` |
| `jobs.retention` | `Duration`, `Min(1h)` | `720h` (30 days) | `JobsRetention()` |
| `jobs.schedule.every` | `Enum(anchored, after_start, after_finish)` | `anchored` | `JobsScheduleEvery() jobs.Timing` |

A value that is zero or negative at run time is the default, not a panic. Each
setting but `concurrency` is read each time it is used, so a mutable setting
takes effect without a restart. **`jobs.schedule.every` is read when a job is
scheduled and stored in its `Schedule`**: changing it later doesn't shift jobs
already scheduled (point 2 in §11).

## 9. Errors (`errors.jobs.*`) and labels

Every public error is declared with `github.com/epistemer/errors` and carries a
kind; the keys are permanent.

| Variable | Key | English text | Kind | Meaning |
|---|---|---|---|---|
| `ErrNotFound` | `errors.jobs.not_found` | `job not found` | `NotFound` | `Get`, `Cancel` or `Delete` on a missing job |
| `ErrRunning` | `errors.jobs.running` | `job is running` | `Conflict` | `Schedule` or `Delete` of a running job (Q13) |
| `ErrInvalid` | `errors.jobs.invalid` | `job is not valid` | `Invalid` | a bad name, key, schedule, `Timeout` or `MaxAttempts` |
| `ErrPayloadTooLarge` | `errors.jobs.payload_too_large` | `job payload is too large` | `Invalid` | a payload over 4 KiB |
| `ErrLeaseLost` | `errors.jobs.lease_lost` | `job lease was lost` | `Conflict` | a stale token; the run's outcome is dropped |
| `ErrAlreadyRunning` | `errors.jobs.already_running` | `job runner is already running` | `Conflict` | `Run` called twice on one `Jobs` |
| `ErrShutdownTimeout` | `errors.jobs.shutdown_timeout` | `a job did not stop in time` | `Unavailable` | `Run` returned with a run still going |
| `ErrSchema` | `errors.jobs.schema` | `job store schema is missing or too old` | `Unavailable` | `pgx.New` found no or an older schema |

Phase labels are `jobs.phase.queued` … `jobs.phase.expired`, English the phase
name made readable ("Queued", "Done"…). They are `i18n.Key` handles in the
package, because a module can't yet ship a `labels/v1` file an app consumes (the
same gap as messages' F42); publishing them as data waits for genx (point 3, §11).

## 10. Out of v0.1

Cron and ISO 8601 schedules, time zones, windows (v0.2; the persisted
`Schedule` leaves room: an IANA zone, a gap runs once at the end, a fold runs
once the first time); `jobs/bolt` (v0.2); `LISTEN/NOTIFY` wake-ups (v0.2);
overlap strategies; per-task failure strategies and timeouts; pause and resume;
missed-run recovery per job; results and payload history; a job admin page (an
app builds it from `List` and the `Recorder`); distributed rate limits; messages
on jobs (messages' own amendment, v0.5 of messages, after jobs v0.1.0).

## 11. Open points before the lock

Each has a default; all eight took it at the lock of 2026-12-11.

1. **`Every`'s first run.** Default: at the `Schedule` call (an immediate first
   run), then on the timing's grid; `Starting(t)` sets the first run and the
   anchor. Alternative: one interval after the call.
2. **When `jobs.schedule.every` is read.** Default: when the job is scheduled,
   and stored with it, so config changes don't move scheduled jobs.
   Alternative: read at every tick (a config change moves every job's phase).
3. **Phase labels as data.** Default: `i18n.Key` handles in the package now;
   publish a `labels/v1` file when genx can ship one from a module.
4. **Store authors' surface.** Default: `Schedule`'s accessors, `Next`,
   `RestoreSchedule` and the binary form are exported from `jobs` (a store is
   another module and needs them). Alternative: a `jobs/storekit` package.
5. **`Job.NotAfter` and `Expired` in v0.1.** Default: yes, because messages'
   deadline needs them (§6). Alternative: add them with messages' amendment.
6. **The poll for `Enqueue`.** Default: a job written by `pgx.Enqueue` is seen at
   the next poll (`jobs.poll`, 30 s) in v0.1; `LISTEN/NOTIFY` in v0.2.
   Alternative: ship the notify now.
7. **Tasks in one run are sequential.** Default: yes; a task wanting parallel
   work uses `errgroup` inside itself.
8. **`jobs.retention` pruning.** Default: the loop prunes once an hour with
   `Store.Prune`; an app can call it from its own job.

## 12. Amendments

Each clarifies or adds; none changes what an app already writes against v0.1.

- **A1 (2026-12-11, Claude): `ErrCancelRequested`.** `Store.Renew` returns
  `ErrCancelRequested` (`errors.jobs.cancel_requested`, `job cancellation was requested`,
  `Conflict`) when another process asked to cancel the running job, so the
  runner cancels the tasks' context at its next heartbeat; the store turns the
  run's outcome into `Cancelled` whatever it was. `Cancel` from the process
  that holds the run still cancels at once.
- **A2 (2026-12-11, Claude): helpers for stores and apps, additive.**
  `ParsePhase`, `Job.Validate` (the checks `Schedule` runs, for a store's own
  `Enqueue`), `NewRunID`, `IdempotencyKey(name, key, runID)`, `Filter.PageLimit`,
  `MaxPayload` (4 KiB), the `Reason*` constants of `Event.Reason`, the
  `Default*` constants of §8's table, and `Schedule.IsZero`.
- **A3 (2026-12-11, Claude): a task's context reaches the run's transaction.**
  On a transactional store, `Put`, `Get`, `List`, `Delete` and `RequestCancel`
  called with a task's context run in the run's transaction, so `j.Schedule`
  from a task commits or rolls back with the run (guarantee 3). `Claim`,
  `Renew`, `Begin` and `Finish` never do. An `Every` schedule whose start is
  zero starts at the store's time when it is put.
- **A4 (2026-12-11, Claude): a database store follows the test clock.**
  `jobstest.Clock.Watch(func(now time.Time))` calls a function now and after
  every `Advance`; `pgx.Store.Follow(clock)` uses it to move `jobs_now()` on a
  store built `WithTestClock()`. `pgx.SchemaVersion` (1) is the version
  `New` checks, written as the `jobs` table's comment.
- **A5 (2026-12-11, Claude): limits the runner applies.** A job claimed with
  its attempts past `MaxAttempts` is failed by the runner (reason
  `lease_lost`) rather than by the store; a first attempt claimed after
  `NotAfter` is `Expired`. A `MaxAttempts` of 0 and an `Every` schedule's
  zero timing are stored as 0 and read from the settings when the job runs or
  is scheduled, so `pgx.Enqueue`, which has no settings, writes the same
  rows as `Schedule`.
- **A6 (2026-12-14, Claude, from the cross-model review): runs that must not
  go on.** `Claim.CancelRequested` reports a cancel requested while an earlier
  claim held the job; the runner then finishes it `Cancelled` without running
  it, so a cancel survives the death of the runner that held the job. A
  shutdown that lands between `Claim` and `Begin` puts the run back
  uncounted, as a shutdown during the tasks does. Once `Run` returns
  `ErrShutdownTimeout`, the runs it gave up on stop renewing their leases, so
  the lease frees the job as §4.1 says. A task whose run's context ended
  (cancel, timeout, lost lease, shutdown) is the last one to start.
- **A7 (2026-12-16, Claude, for epistemer's "no magic strings"): declared
  kinds, additive.** A job name can be declared once as a Go value, so the
  code that handles, schedules and cancels its jobs can't misspell it:

  ```go
  type Kind struct{ /* the name */ }

  func Declare(name string) Kind      // panics on an invalid name or a second Declare of it
  func Kinds() []Kind                 // the process's kinds, sorted by name
  func LookupKind(name string) (Kind, bool)
  func (k Kind) Name() string         // Job.Name, Run.Name, Event.Name of its jobs
  func (k Kind) String() string
  func (k Kind) IsZero() bool
  func (k Kind) Job(key string, s Schedule) Job
  func (j *Jobs) HandleKind(k Kind, task Task, more ...Task) // panics on the zero Kind, and as Handle
  ```

  `Handle`, `Job.Name` and the store keep their strings, so nothing an app
  wrote against v0.1 changes; the guide and the package example use kinds.
- **A8 (2026-12-22, Claude, from the cross-model review): a kind instead of its
  name, additive.** `Kind.Name()` of a `Kind` that was never set, or that
  `LookupKind` didn't find, is `""`, and `Filter{Name: ""}` lists every job, so
  one missing value turned "this kind's jobs" into all of them; and `Cancel` and
  `Get` take two strings, so a key and a name swapped compile and read as
  `ErrNotFound`. Three methods take the kind itself:

  ```go
  func (j *Jobs) CancelKind(ctx context.Context, k Kind, key string) error
  func (j *Jobs) GetKind(ctx context.Context, k Kind, key string) (State, error)
  func (j *Jobs) ListKind(ctx context.Context, k Kind, f Filter) (page []State, next string, err error)
  ```

  Each is `ErrInvalid` for the zero `Kind`, before the store is asked;
  `ListKind` also for an `f.Name` that is another kind's. `HandleKind` still
  panics on it, since that is a mistake found at start. `Cancel`, `Get`, `List`
  and `Filter` are unchanged. Not added: a check that every declared kind has a
  handler. `Kinds()` is the process's, and a process may schedule a kind that
  another one handles (§4: a name with no task is allowed), so only the app
  knows which kinds a runner must handle.
- **A9 (2026-12-26, locked by epistemer): what a failure means to the app's
  record, additive.** When a run failed for good only the `Recorder` heard of it,
  outside any transaction, so a stop at that moment left the app's own record
  saying "being sent" for ever. A kind can now say it once:

  ```go
  // WhenFailed is called when a run of k's fails for good or expires, in the
  // transaction that writes that outcome (pgx.Tx(ctx)): both are kept, or neither.
  func (j *Jobs) WhenFailed(k Kind, f func(ctx context.Context, r Run, s State) error)
  ```

  *When.* The last attempt failed or was `Permanent`; the attempts were found
  spent at the claim; `NotAfter` passed before the start. `s.Phase` is `Failed` or
  `Expired` and `s.LastError` the run's error. Not for an attempt that is tried
  again, and not for a cancelled job, whose record is written by whoever cancels
  it. For an `Every` job, each run that fails for good.
  *How.* The attempt's scope is discarded first, since it may hold locks on the
  record `f` writes. Then one new scope carries `f` and the outcome.
  *If f fails* (an error or a panic, or the commit), the run is over but its end
  isn't written: the job is `Queued` with its `LastError` and its attempts, for
  `jobs.retry.max_backoff`. Then `f` is called again, and the tasks are not. So
  `f` may be called more than once, and on a store with no transactions also when
  only writing the outcome failed. It is tried until it succeeds, the job is
  cancelled or moved, or a release no longer has an `f` for the kind.
  *Limits.* `f` has `jobs.shutdown_timeout`. It can't `Schedule` its own job, which
  is still running. `WhenFailed` panics on the zero `Kind`, a nil `f`, a second
  call for a kind, a kind `HandleKind` wasn't given yet, and after `Run` or
  `RunDue` began.

  For store authors, all additive: `Scope.Commit` also takes a `Failed` or
  `Expired` outcome, and is `ErrCancelRequested` with nothing kept if a cancel was
  requested; `Scope.Rollback` with a zero `Outcome` only discards, and the run
  stays claimed; `Outcome.Held` keeps such a run for its end alone, and the next
  claim reports it as `Claim.Ended` with `Claim.LastError` and counts no attempt.
  `storetest` has a case for each. `jobs/pgx` needs no change of its schema. On
  `pgx/v0.1.0` a first call of `f` is one commit too, but a run whose `f` failed is
  written as `Failed` at once and `f` isn't tried again: use `pgx/v0.2.0`.
- **A10 (2026-12-27, Claude, from the cross-model review of A9): an end that a
  stop can't undo.** No name changes.
  *First that it is over, then f.* While `f` ran, the row still said that the run
  was going on. A process that stopped there had the next claim run the tasks: a
  job past its `NotAfter` ran late, and a `Permanent` run ran again. Now, where
  attempts are left or none was made, the runner writes a `Held` outcome with no
  wait first, and calls `f` at the claim that follows. A run with its attempts
  spent needs no such step.
  *f's errors are its own.* One that wrapped `ErrLeaseLost` or `ErrCancelRequested`
  was taken for the store's, and dropped the end or cancelled the job. It is held
  like any other.
  *After `ErrShutdownTimeout`* a run that `Run` gave up on (A6) doesn't start `f`
  or make its lease longer: the end is held for the next process.
  *What f is told.* For an expired run `r.Attempt` is always 0 and `s.LastError`
  always empty. The `Event` of a held end has the reason `permanent`, `lease_lost`
  or `expired` as before it was held; a timeout is told as `transient`, since the
  reason isn't stored, and so is a `Permanent` last attempt.
  *Stores.* `WhenFailed` needs one that keeps a `Held` outcome. On `pgx/v0.1.0` an
  expired or `Permanent` run now ends without `f`: use `pgx/v0.2.0` or later.
