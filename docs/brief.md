# neozp `jobs`: design brief

> Written on 2026-12-01, the third of the three new packages (neozp
> decision D5: messages, then files, then jobs). Decisions marked
> **epistemer** were made by epistemer. Decisions marked **(Claude)** were
> settled while writing this brief and can be overturned before the
> interface is locked. Open questions (§10) each have a default, which an
> unanswered one takes. zp appears only as counts and shapes.
>
> This brief starts from Confab's iteration 4
> ([example#17](https://github.com/epistemer/example/pull/17)), which wrote
> a scheduler by hand, as messages' brief started from Confab's outbox.
> Its code is cited by path; its findings are F59–F65 in Confab's
> `docs/findings.md`.
>
> Revised the same day after [review 0001](reviews/0001-brief.md), by the
> other model family: a claim token, a runner-owned heartbeat, a run id, a
> persisted `Schedule`, and a store clock (§§3–6, Q1–Q3, Q7, Q11, new Q13–Q14).
>
> **Revised on 2026-12-02 to epistemer's answers to Q1–Q14** (§10), made after
> the spikes ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md),
> [ADR 0002](adr/0002-spike-s5-pgx-claim.md)). Three of them change the shape:
> **jobs is the engine** messages' queued mail runs on (D16); **`pgx` comes
> first**, because the tasks of one run share one Postgres transaction that
> also carries the run's outcome (D17, D18); and **`Every`'s timing is an
> option per schedule** with an app-level default (D19). §14 lists what
> changed and why. [interface.md](interface.md) is drafted from this brief for
> epistemer's lock.

## 0. How to use this brief

This is neozp's eleventh package. The module path is
`github.com/epistemer/jobs`.

1. Read the sibling repositories for their conventions: `docs/interface.md`
   (a locked contract with a decisions table and amendments),
   `docs/roadmap.md`, `docs/status.md`, `docs/adr/`, CI. Load the `cfgx`,
   `errors`, `i18n` and `messages` skills. messages is the closest model: a
   durable queue in bbolt, a loop with leases and backoff, a test clock.
2. Set the module up like theirs: Go 1.27, MIT, the same CI jobs.
3. Write the design records from this brief: ADR 0001 from §§1–3,
   `docs/interface.md` from §§4–8 for epistemer to lock after the spikes
   (§11), and keep [roadmap.md](roadmap.md) current.
4. zp is private and read-only. Keep its business and its providers' names
   out of this repository. The examples use Confab or a toy shop.

## 0.1 Vocabulary

A short list, because the same words meant different things in the first
draft ("terminal" confused its first reader):

- **A task** is a plain Go func, `func(ctx, Run) error`. It is code, so it can
  not be stored; the app registers it **by name**: `j.Handle("cfp.close",
  closeCFP, mailSpeakers)`.
- **A job** is the stored record that says *which* named functions to run,
  *when*, and with what: a name, a key, a payload (at most 4 KiB), a schedule,
  and its state. Scheduling the same (name, key) again moves it.
- **A run** is one execution of a job: `Handle`'s tasks, in order, once. A job
  created with `At` has one run; an `Every` job has one run per tick. A run has
  an id and may be **attempted** more than once (retries, a takeover after a
  crash); the idempotency key is the same for all of a run's attempts.
- **A phase** is where a job is: `Queued`, `Running`, and the four **finished**
  phases `Done`, `Failed` (retries exhausted, or `Permanent`), `Cancelled`,
  `Expired` (its `NotAfter` passed before it ran). "Finished" replaces the
  earlier "terminal"; `jobs.retention` is how long jobs in a finished phase are
  kept for an activity page (30 days) before the package deletes them. A
  queued or running job is never deleted, and an `Every` job's record stays
  while it is scheduled.

## 1. What Confab and zp teach

### 1.1 Confab, by hand

Confab's job code is `internal/confab/jobs.go` and `reminders.go` (about 250
lines), tested by `jobs_test.go` and a browser test. What it needed:

- **Run once, at a date.** Close the call for papers at `cfp.closes_at`.
  Schedule again for the same (name, key) and the job *moves*; schedule with
  no date and it is *withdrawn*. A job is identified by a name and a key:
  `cfp.close` / `cfp`. This is not cron: no job in Confab repeats.
- **Be safe to run twice.** The loop is at-least-once: a handler that dies, or
  outlives its lease, is run again. Closing a closed call changes nothing; the
  reminder skips whoever already has one. Everything a handler does must be
  idempotent, and the package can't make it so.
- **One process runs a due job.** The row is claimed with `FOR UPDATE SKIP
  LOCKED` and a lease; four runners over forty jobs ran each exactly once.
- **Retry with backoff, then stop.** 30 s doubling per attempt, five attempts,
  then `failed` with the last error kept for an activity page.
- **Shut down cleanly.** `Run` returns after the job it is running returns.
  The handler gets the context, so shutdown tells it to stop. The outcome is
  written even when the context has ended, so a job that finished never runs
  again for want of a context; a job that returned an error only because
  shutdown cut it off goes back to `Queued` at once, uncounted (§4.1). Only a
  handler that never returns is left `running`, and its lease frees it.
- **Sleep until the next job, not for a fixed poll.** The wait is the time to
  the next queued job, capped by a poll interval; `Schedule` in the same process
  wakes the loop. The browser test relies on it.
- **Be testable without waiting.** The runner takes a clock; `RunDue` runs what
  is due now and returns, so a test advances the clock and calls it.
- **Claim only what you can run.** A runner claims only the names it has
  handlers for, so a process that doesn't know a job never fails it.

What it did not need, and shows the shape of: no cron; no overlap policy (one
row per (name, key), and a running job is never rescheduled); no result beyond
state and last error; no per-job timeout beyond the lease.

### 1.2 What the hand-written version got wrong or left to the app

- **A job's effect lives somewhere else** (F59). `cfp.close` writes cfgx's
  settings, which are per instance, so with two replicas only the one that
  ran the job closes. The job table is shared; the state a job changes must
  be too. This is the jobs brief's one warning, not its feature.
- **Dual writes** (F65). Scheduling happens after the settings save commits;
  the reminder is queued after the talk's state commits. Neither is atomic
  with the thing that caused it. What the job table makes cheap is a
  *reconcile* job: every N minutes, make the reminders match the talks'
  states, safe to repeat. That needs "every N", which `run at` does not give.
- **At-least-once needs a key** (F64). The reminder job sends, then records the
  id; a crash between sends it again. messages needs `Once(key)` to close it;
  jobs hands every run a stable idempotency key (§4) for exactly this
  (epistemer, 2026-12-02: left to jobs, so messages gets no `Once`).
- **Activity.** A job's state (`queued`, `running`, `done`, `failed`, attempts,
  last error) wanted a page. The package should expose them as data and a
  `Recorder`, as messages does.

### 1.3 zp, as a record of needs

zp's scheduler (about 4,000 lines, 1,000 of them tests) does far more:

- cron and ISO 8601 schedules, a time zone per job, a bounded window in
  which a schedule is active;
- every run stored in the database as an execution (pending, running,
  success, partially failed, totally failed, timed out, missed), unique on
  (job, scheduled time), so two processes can't create the same run;
- jobs of several tasks, with a failure strategy and per-task timeouts;
- an overlap strategy when the previous run is still going (skip, queue,
  run concurrently);
- recovery on boot: runs missed while the process was down are marked
  missed, or run, by a per-job strategy;
- a worker pool to bound concurrency, and a reaper that marks tasks running
  too long as stale;
- pause, resume and update of a job at run time, from an admin page;
- an idempotency key per task attempt, because some tasks move money.

Confab needs none of the scheduling features zp has beyond "run at a date",
and every one of zp's guarantees is something Confab's handlers would lean on
sooner or later. The brief's job is to say which belong in v0.1 (§§3, 9).

## 2. The idea

`jobs` runs functions at times, durably, in one process or several, with the
guarantees an app can state in a sentence:

- a job runs **at least once** at or after its time, in **one** process at a
  time;
- a handler gets a **stable idempotency key** for each execution, to hand to
  anything outside the app that must not do a thing twice;
- a failure retries with backoff and then stops, keeping its error;
- shutdown is clean and a crash loses no job.

Two kinds of schedule: **at** a time (once) and **every** duration or cron
expression (repeating). v0.1 builds *at* fully and *every* as the simplest
case of it (§3, D4).

A run is made of **tasks**, and on the Postgres store all of a run's tasks
share **one transaction**, handed to each of them, that also writes the run's
outcome: the run's database effects and its outcome commit together or not at
all, and a run that lost its lease cannot commit its effects (§5.1). That is
what makes `pgx` the first store (Q1) and the reason a job can leave a
database consistent where a retried, non-transactional handler can only be
made safe.

jobs is **the engine for asynchronous work** in a neozp app: its own jobs,
and messages' queued mail (§8, D16). The dependency points one way: messages
depends on jobs, jobs imports no neozp package, and every other package
(auth, cfgx, i18n) exposes plain methods (`auth.Sweep`, `Compact`) that the
app registers as tasks.

The package is a library with small interfaces, as the others are: a `Store`
holds the jobs and opens a run's scope, a `Registry` maps names to tasks, a
`Runner` claims and runs them. Config is read through a getter interface and a
schema fragment, as messages' is.

## 3. Decisions

| # | Decision | By |
|---|---|---|
| D1 | A job is identified by `(name, key)`; scheduling the pair again moves it | (Claude), from Confab |
| D2 | Delivery is at-least-once; the package never promises exactly once, and hands each execution an idempotency key | (Claude) |
| D3 | A job is run by one or more **tasks**, each `func(ctx, Run) error`, registered by name; an error retries the run, `jobs.Permanent(err)` stops at once, `jobs.RetryAfter(d, err)` lets a provider's hint set the wait | (Claude); tasks: epistemer (Q1, 2026-12-02) |
| D4 | v0.1 has `At(t)` and `Every(d)` (a duration, anchored, no catch-up: Q3); a `Schedule` is a value the store persists, so cron and ISO 8601 are v0.2 variants of it | (Claude) |
| D5 | The store is an interface that owns its clock and opens a run's scope; v0.1 ships `jobs/pgx` (Postgres, replicas, a transaction shared by a run's tasks) and a conformance suite any store passes, with an in-memory store in `jobstest`; `jobs/bolt` follows in v0.2 for single-process apps | epistemer (Q1, 2026-12-02; replaces Claude's bolt-first default) |
| D6 | One execution of a job at a time: scheduling while it runs is refused (`ErrRunning`; Q13), `Every` never overlaps itself, and cancelling a running job is a request the outcome honours | (Claude) |
| D7 | Libraries log with `log/slog`; the app bridges it | epistemer (standing) |
| D8 | Config through a getter interface and a `jobsschema` nested module, as messages' | epistemer (standing) |
| D9 | Records in bbolt are protobuf | epistemer (standing) |
| D10 | Every user-visible text (an admin page's states, error messages) is an i18n key; the package publishes its labels as `labels/v1` data and never imports i18n for them | epistemer (standing) |
| D11 | The test clock and `RunDue` are part of the public API (`jobstest`) | (Claude), from Confab |
| D12 | A runner claims only the names it has handlers for | (Claude), from Confab |
| D13 | Moving zp onto it is out of scope | epistemer (D-2026-11-16) |
| D14 | Every claim carries a token, and `Finish` and the lease's renewal are refused with `ErrLeaseLost` for a stale one; the runner renews the lease itself while a handler runs | (Claude), review 0001 |
| D15 | A run has a persistent id, made when the run is created and kept across retries and lease takeovers; the idempotency key is built on it | (Claude), review 0001 |
| D16 | **jobs is the engine.** messages' queued mail runs as jobs of the name `messages.deliver` (payload: the message id; the content stays in messages' own bbolt; a reconcile job heals a crash between the two stores); messages v0.5 depends on jobs. Secret kinds never touch disk, so they stay in messages' memory loop and are not jobs. No other neozp package imports jobs | epistemer (2026-12-02) |
| D17 | A run's tasks share **one transaction** on a store that has transactions, which carries the run's outcome. The core `Store` stays database-agnostic: the transaction reaches a task through its context, by an accessor the store's own package provides (`pgx.Tx(ctx)`) | epistemer (Q1, 2026-12-02) |
| D18 | A `Handle` takes an ordered list of tasks; they run in order in one run and share the store's scope; a failed task fails the run and, on `pgx`, rolls back every task's effects | epistemer (Q1, 2026-12-02) |
| D19 | `Every(d)`'s timing is a per-schedule option (`Anchored`, `AfterStart`, `AfterFinish`) with an app-level default, `jobs.schedule.every`, whose own default is `Anchored` (first + k·d) | epistemer (Q3, 2026-12-02) |

## 4. The model

The contract is [interface.md](interface.md); this is the shape. Names are
proposals until epistemer locks it.

```go
package jobs

// A Job is the stored record of one scheduled piece of work.
// Name and Key are [a-zA-Z0-9._:-], at most 64 and 128 bytes: they end up in
// a provider's idempotency header and in a store's index.
type Job struct {
	Name, Key   string
	Schedule    Schedule
	Payload     []byte        // optional, opaque, at most 4 KiB (Q5)
	MaxAttempts int           // total attempts of a run, the first included; 0: the config's
	Timeout     time.Duration // 0: none (Q7); the tasks' context ends at it
	NotAfter    time.Time     // zero: none; after it an unstarted job is Expired (messages' deadline)
}

// A Schedule is a value, not a function: the store persists it, so another
// process or a restart can compute the next run. It is sealed; v0.2 adds
// Cron{expr, IANA zone, window} as another variant.
type Schedule struct{ /* unexported */ }
func At(t time.Time) Schedule                      // once; a time in the past runs at once
func Every(d time.Duration, o ...EveryOption) Schedule // d > 0, else Schedule returns ErrInvalid
func Timed(t Timing) EveryOption                   // Anchored (default), AfterStart, AfterFinish (D19)

// A Run is what a task gets: one execution of the job's tasks.
type Run struct {
	Job
	ID          string    // 128 bits, made with the run (D15)
	Attempt     int       // 1 for the first attempt of this run
	Task        int       // 1-based index of this task in the run
	ScheduledAt time.Time // when this run was due; never changes across attempts
	// IdempotencyKey is the same for every attempt of this run, in every
	// process: "<name>/<key>/<run id>", at most 229 bytes.
	IdempotencyKey string
}

// A Task is plain Go. A store with transactions puts one in ctx (D17).
type Task func(ctx context.Context, r Run) error

func Permanent(err error) error             // stop retrying this run
func RetryAfter(d time.Duration, err error) error // retry no sooner than d

type Jobs struct{ /* store, registry, runner */ }

func New(s Store, cfg Config, opts ...Option) (*Jobs, error)
func (j *Jobs) Handle(name string, task Task, more ...Task)        // before Run
func (j *Jobs) Schedule(ctx context.Context, job Job) error        // new, moved, or ErrRunning
func (j *Jobs) Cancel(ctx context.Context, name, key string) error
func (j *Jobs) Get(ctx context.Context, name, key string) (State, error)
func (j *Jobs) List(ctx context.Context, f Filter) ([]State, string, error) // a page and the next cursor
func (j *Jobs) Run(ctx context.Context) error                      // until ctx ends; waits for the running run
func (j *Jobs) RunDue(ctx context.Context) (int, error)           // for tests and one-shot commands
```

`State` carries `Name`, `Key`, `Phase` (`Queued`, `Running`, `Done`, `Failed`,
`Cancelled`, `Expired`), `ScheduledAt`, `AvailableAt` (when a retry or a
takeover may run it), `Attempts`, `LastError`, `Finished`. `Filter` has a
`Limit` and a `Cursor`: a list is a page. A `Recorder` option receives an
`Event` on every transition, as messages' does, so an app builds an activity
page (Confab's `/admin/activity` already shows messages' this way).

### 4.1 Execution rules

- **Claim.** A runner claims the earliest available `Queued` job whose name it
  handles, or a `Running` job whose lease ended, and in one transaction sets
  `Running`, a lease, a fresh claim token, and **`Attempts + 1`**. A job found
  with `Attempts` already at its maximum is failed (or, for `Every`, handled
  as an exhausted run, below) instead of run: a handler that crashes the
  process can't loop forever.
- **Lease.** `lease` is configurable (default 5 min). The runner renews it
  itself, every `lease/3`, while the handler runs (D14); there is no `Extend`
  for a handler to call. A renewal or an outcome with a stale token fails
  with `ErrLeaseLost`; the handler's context is cancelled the moment the
  runner learns the lease is lost, and its outcome is dropped.
- **Tasks and the scope.** After the claim commits (so every runner sees the
  lease), the runner asks the store for a **scope** for the run and runs the
  tasks in order with the scope's context; the first error stops the run. On
  success the scope commits **the tasks' effects and the outcome row in one
  transaction** (on `pgx`: the update `WHERE token = …` matching no row is
  `ErrLeaseLost`, and the whole transaction, effects included, rolls back); on
  failure it rolls back and the outcome is written by its own short
  transaction. A store with no transactions (the in-memory and bolt stores) has
  a scope that carries none and writes the outcome as `Finish` does.
- **Outcome.** `nil` → `Done` (for `Every`, `Queued` at the next tick, with a
  new run id and `Attempts` 0). An error → `Queued` at `AvailableAt = now +
  backoff(attempt)` (or the later of that and a `RetryAfter`'s duration) until
  `MaxAttempts`, then `Failed`. A job past its `NotAfter` that hasn't started
  is `Expired`, not run. A panic is recovered
  and is an error (its stack goes to the log, its message to `LastError`).
  `Permanent` → `Failed` at once. **For `Every`, a run that fails for good
  (attempts exhausted, or `Permanent`) fails that run, not the schedule:** it
  records `LastError`, emits a `Failed` event for the `Recorder`, and queues
  the next tick; `Cancel` is how a schedule ends.
- **Shutdown.** When `Run`'s context ends, handlers' contexts end and `Run`
  waits for them up to `jobs.shutdown_timeout` (default 30 s). An outcome is
  written with a fresh, bounded context, never the ended one. A handler that
  returned `nil` is `Done`; one that returned an error *because the context
  ended* puts the job back to `Queued`, available now, with its attempt not
  counted, so a restart resumes it; one still running at the timeout is left
  `Running` and `Run` returns `ErrShutdownTimeout` (the lease frees the job).
- **Cancel.** `Cancel` on a `Queued` job removes it. On a `Running` job it
  sets `CancelRequested`, cancels the handler's context if it runs in this
  process, and the outcome then becomes `Cancelled`; an `Every` job is not
  queued again.
- **Backoff** is 30 s doubling to `jobs.retry.max_backoff` (1 h), with equal
  jitter, as messages'. With the default five attempts the longest wait is four
  minutes: the cap matters only for a larger `max_attempts`.

### 4.2 What it won't do in v0.1

No overlap policies (D6 is the only one), no pools beyond `concurrency` (a
number of run goroutines, default 1), no per-task failure strategy (a failed
task fails the run), no missed-run recovery for `Every` (a job due while the process was down runs once on
return, not once per missed tick), no job history beyond the last outcome, no
admin UI (ui builds one from `List`).

## 5. Storage

The `Store` interface is small, and it owns the clock (D5): a store is built
with a `Clock`, and its methods take no `now`. A database store reads its own
time, so replicas' clocks never decide a lease; `jobstest.Clock` is how a
test moves time against any store, including the database one (§5.1).

`Put(job)` (upsert by (name, key), refusing a running one, creating the run
id), `Delete`, `Get`, `List(Filter)`, `Claim(names, lease) (Claim, bool)`,
`Renew(token, lease)`, `Finish(token, outcome)` (both `ErrLeaseLost` on a
stale token), `Begin(Claim) (Scope, error)` (the run's scope, §5.1),
`RequestCancel`, `Wait(names) (time.Duration, bool)` (how long until the next
job or lease takeover is available, **on the store's clock**, so no runner
subtracts two clocks and none can spin), and `Prune`. Everything else is the
runner's.

### 5.1 `jobs/pgx`, first (v0.1)

A **nested module**, so the root doesn't need pgx. One table `jobs` and a
one-row `jobs_clock`; the app applies the shipped SQL with its own migration
tool (neozp D12 R3). Spike S5 ([ADR 0002](adr/0002-spike-s5-pgx-claim.md)):
the claim is `SELECT … FOR UPDATE SKIP LOCKED` with the database's `now()`,
and a claim token; every `Store` method is one or two plain statements, and a
stale token matches no row (`ErrLeaseLost`). 390–420 claim-and-finish a second
on one machine.

**The shared transaction (D17, D18).** `Begin(claim)` opens a transaction on a
**second** connection after the claim has committed (the lease must be visible
to every runner and to the heartbeat, so it can't live inside the run's
transaction). It does not lock the job's row; the heartbeat renews the lease
from the pool meanwhile. The scope's context carries the transaction;
`pgx.Tx(ctx) pgx.Tx` returns it, so every task writes in it. On commit, one
statement sets the outcome `WHERE token = $…`: zero rows is `ErrLeaseLost` and
the transaction rolls back, **so a run that lost its lease cannot commit its
database effects**. That is the exactly-once-in-the-database property; effects
outside the database (an email, a payment) still need the idempotency key, and
the guide says so. A long run holds a transaction and a connection open: give
it a `Timeout`, and keep tasks short.

**Enqueueing in the app's transaction.** `pgx.Enqueue(ctx, tx, job)` puts the
job in the caller's own transaction, so a business change and the job that
follows it commit together (the answer to F65 where the app keeps its state in
Postgres). The in-process wake-up needs the runner to see it: v0.1 relies on
the poll (`jobs.poll`) for rows written by `Enqueue`, and `LISTEN/NOTIFY` is
v0.2.

**The clock in tests.** `jobs_now()` is a function over `jobs_clock(skew)`:
production leaves the skew at zero (`now()`); `jobstest.Clock.Advance` updates
it, so the one conformance suite moves time on a database store (proposal P2).

### 5.2 `jobstest`'s in-memory store (v0.1) and `jobs/bolt` (v0.2)

The in-memory store is for tests and is exercised by the same suite; it has no
transactions. `jobs/bolt` follows for single-process apps (D2's "one process"):
protobuf records in **one primary bucket** keyed by `<uint16 len(name)><name>
<key>`, and **one index** keyed by `<uint16 len(name)><name><wake time,
sign-flipped big-endian><key>`, where the wake time is `AvailableAt` of a
`Queued` job and the lease end of a `Running` one. `Claim` and `Wait` then
cost `O(names × log N)` and a job is one bucket ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md):
1.7 µs for a `Wait` at 100,000 jobs, 2.4 ms for a due claim with fsync, 291
bytes a job). **`Claim` looks at the index in a read-only transaction and opens
a write transaction only when something is due** (P1: a write transaction for
nothing due cost 1.9 ms). It writes twice per job, so it **defaults to its own
file**; sharing the app's `*bbolt.DB` is allowed with the cost named. Finished
jobs go after `jobs.retention` (30 days), pruned by the loop. `bolt.Enqueue(tx,
job)` is its `pgx.Enqueue`.

### 5.3 The conformance suite

`jobs/storetest`, run by every store (the in-memory one, `pgx`, later `bolt`):
schedule, move, withdraw, claim exclusivity under concurrency (Confab's
four-runners test), lease takeover, a stale token refused, `Finish` after a
takeover, attempts counted at claim, a crash between claim and finish, outcome
after a cancelled context; its first cases are the spikes' tests (P4:
exactly-once under four runners, takeover with a stale token refused, a poison
job failed, shutdown putting a job back, `Every` across an outage). A store
that declares `Transactional` also runs the scope cases: tasks' effects and the
outcome commit together; a stale token rolls the effects back; a failed task
rolls back and records the failure.

## 6. Configuration

Through `jobs.Config` (getters), with a `jobsschema` nested module providing
the cfgx fragment as messages' does: `jobs.concurrency` (1), `jobs.lease`
(5 m), `jobs.max_attempts` (5, total attempts of a run, the first included),
`jobs.retry.max_backoff` (1 h), `jobs.poll` (30 s, the longest sleep when
nothing is due), `jobs.shutdown_timeout` (30 s), `jobs.retention` (30 days),
`jobs.schedule.every` (`anchored`, `after_start` or `after_finish`: the timing
an `Every` schedule takes when it names none, D19; read when the job is
scheduled and stored with it, so a later config change doesn't shift jobs
already scheduled), and, from v0.2, for the bolt store its file (`jobs.bolt`)
or a bucket in an existing `*bbolt.DB` the app passes in. The `pgx` store takes
a `*pgxpool.Pool` from the app: no setting.

cfgx settings can change while the process runs, so the brief says when each
is read: `concurrency` is read once, when `Run` starts; the others are read
each time they are used. A value that is zero or negative is the default, not
a panic. `Handle` registers a name once and only before `Run` or `RunDue`:
a duplicate name, or a call after they start, panics.

## 7. Development and tests

- `jobstest`: a `Clock`, an in-memory `Store` (no transactions), `Run`
  helpers (`RunDue`, `AssertRan`, `AssertFailed`, `RunTwice`), and
  `jobs/storetest`, the conformance suite every store runs. `pgx`'s tests need a
  PostgreSQL (`JOBS_TEST_DSN`, a service in CI); the rest need nothing.
- Confab's tests become the package's first: a job runs once at its date;
  retry with growing delays then fails; a lease ends and another runner takes
  over; many runners, each job once; withdrawing a queued job.
- A fuzz test of `Schedule`'s binary form (the bolt store's records, v0.2) and
  a crash test: kill the process between claim and finish and run again.
- A transaction test on `pgx`: two tasks write in the shared transaction, the
  second fails, and neither's write is visible; a run whose lease was taken over
  commits nothing.
- Tests for each rule of §4.1 that a clock can reach: a stale token after a
  takeover (`Finish` refused, the second run's state untouched); a run id kept
  across retries and a takeover and new for a moved job; `Every` kept going
  after a run fails for good; a handler that kills the process stops after
  `max_attempts`, not never; shutdown leaves a cancelled handler `Queued` and
  uncounted; a panic is an error; cancelling a running job.

## 8. ui, handlers, auth, messages, Confab

- **ui** needs nothing from jobs; an activity page is the app's table over
  `List`, with the `Recorder` for live updates. A `jobs.Labeler` (state to an
  i18n key) is published as labels data, as models' enum labels are.
- **handlers**: a route can `Schedule` or `Cancel`; there is no directive. A
  job's name is a string in code.
- **auth**: `auth.Sweep` and the tokens' expiry run as a task of an
  `Every(1h)` job (which keeps going when a run fails) instead of Confab's
  bare goroutine; auth keeps its own `Sweep` method and imports nothing of jobs.
- **messages (D16).** jobs is the engine messages' *ordinary* mail runs on:
  `messages.Send` creates a job `messages.deliver` / `<message id>` whose
  payload is the message id and whose `NotBefore`/`NotAfter` are the job's
  schedule and `NotAfter`; the message's content and states stay in messages'
  own bbolt (so its protobuf records, its bodyless retention and its masked
  recipient events are unchanged). The task loads the message, calls the
  transport, and records `Sent`; a provider's refusal is `Permanent`, its
  `Retry-After` is `RetryAfter`. A crash between jobs and messages' stores
  (job queued, record missing, or the reverse) is healed by a **reconcile**
  job, an `Every` task of messages. Because `Send` can now enqueue in the
  app's transaction on `pgx` (`Enqueue(tx)`), the F65 gap closes where an app
  keeps state in Postgres. **Secret kinds** (a sign-in code, a recovery link)
  never touch disk (messages D5), so they cannot be jobs: they stay in
  messages' memory loop. messages v0.5 depends on jobs and is its own
  amendment, designed with epistemer; F64's `Once(key)` is answered by the run's
  idempotency key and is not added to messages.
- **Confab** moves to jobs when it is released: `internal/confab/jobs.go`
  becomes a registration, and Confab's table is replaced by the `pgx` store
  (a migration of two tables, one of them `jobs_clock`).

## 9. Out of v0.1

Cron and ISO 8601 schedules, time zones, bounded windows; overlap strategies;
per-task failure strategies and timeouts (a run's tasks are all-or-nothing in
v0.1); missed-run recovery per job; pause and resume; `jobs/bolt` (v0.2);
`LISTEN/NOTIFY` wake-ups; results and payload history; a job admin page (an app
builds it); distributed rate limits. zp has all of these, and each can be
added behind `Schedule`, `Store` and `Option` without changing a handler.

What v0.2's cron must say, so the persisted `Schedule` leaves room for it: it
stores an IANA zone name, not an offset; a wall-clock time that doesn't exist
(spring forward) runs once, at the end of the gap; one that happens twice
(fall back) runs once, the first time. `Every(d)` is a duration and ignores
the zone: a daily job that must stay at 03:00 is a cron job.

## 10. The questions, and epistemer's answers (2026-12-02)

Each question had a default; "Answer" is what epistemer decided, and "Taken"
means the default was taken as written.

| # | Question | Answer |
|---|---|---|
| Q1 | The first store: bbolt only, bbolt and pgx together, or pgx first? | **`pgx` first**, then bolt in v0.2, one conformance suite. epistemer's reason, which the first draft hadn't weighed: **the tasks of one run share one Postgres transaction** that also carries the run's outcome (§5.1, D17, D18). Confab's replica question (F59) is answered by `pgx`. |
| Q2 | "At least once, with an idempotency key", or also "at most once"? | Taken: at least once only; a job that must not repeat uses its key. On `pgx`, a run's *database* effects are in the transaction and happen once or not at all. |
| Q3 | `Every(d)`: from the last start, from the last finish, or anchored? | **A per-schedule option** (`Anchored`, `AfterStart`, `AfterFinish`) with an **app-level default** `jobs.schedule.every`, whose own default is `Anchored` (`first + k·d`, no catch-up, never overlapping) (D19). |
| Q4 | Cron in v0.1? | Taken: no; v0.2, with the library epistemer picks. |
| Q5 | How long may a payload be, and what is it? | Taken: 4 KiB of opaque bytes; a job needing more stores a reference (messages stores its message id). |
| Q6 | Does a handler get a database transaction, as zp's do? | **Reversed: yes, on a store that has transactions.** Every task of a run is handed the run's transaction through its context (`pgx.Tx(ctx)`); the core stays database-agnostic (D17). |
| Q7 | Per-job timeout: the lease or its own? | Taken: its own, optional (`Job.Timeout`); the runner renews the lease while the tasks run, and a lost lease cancels the context. |
| Q8 | Which package owns "the call for papers is closed" state? | Taken: the app, in Postgres; on `pgx` the closing job's own transaction can write it (F59). |
| Q9 | Publish `labels/v1` for states and error keys? | Taken: yes, `jobs.phase.<name>` and `errors.jobs.*`. |
| Q10 | Does `Every` plus a documented pattern cover a reconcile job (F65)? | Taken: yes; the guide shows Confab's reminder reconcile, and messages' own reconcile (D16) is the second example. |
| Q11 | The idempotency key's format. | Taken: `<name>/<key>/<run id>`. |
| Q12 | Does the runner start itself in `New`, or is `Run` explicit? | Taken: explicit `Run(ctx)`. |
| Q13 | `Schedule` of a job that is running: refuse, or keep a pending replacement? | Taken: refuse (`ErrRunning`). |
| Q14 | How long are finished jobs kept, and does a list page? | Taken: 30 days (`jobs.retention`); `List` takes a `Limit` and a `Cursor`. "Finished" means `Done`, `Failed`, `Cancelled` or `Expired`; queued and running jobs are never deleted (§0.1). |

Also decided on 2026-12-02: **jobs is the engine** for messages' ordinary
mail and the dependency points from messages to jobs (D16, §8).

## 11. Spikes (done 2026-12-01)

S1–S4 ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md)) measured the bolt
store, and S5 ([ADR 0002](adr/0002-spike-s5-pgx-claim.md)) the `pgx` claim
against Postgres 16. The brief's shape held on all five, and four proposals
are folded in: **P1** (`Claim` reads before it writes, §5.2), **P2**
(`jobs_now()` over a one-row `jobs_clock`, §5.1), **P3** (the guide states that
a handler can run up to `lease/3` after another process takes over, which the
idempotency key answers for effects outside the database), **P4** (the spikes'
tests are the conformance suite's first cases, §5.3).

Not spiked, and to be measured in M2–M3 before v0.1.0: the shared transaction
under load (a run holding a connection and a transaction for its whole
duration, and the heartbeat renewing from the pool), `Enqueue(tx)` plus the
poll's latency, and idle-in-transaction timeouts on a managed Postgres.

## 12. Risks to check early

- **A job's effect in per-instance state** (F59): the guide must warn, and the
  conformance suite can't test it.
- **At-least-once surprises**: a handler that isn't idempotent. The key helps,
  the docs say so first, and `jobstest` has a `RunTwice` helper that runs a
  handler twice and compares what it did. A heartbeat keeps a *hung* handler's
  job forever, so the guide says to give such a job a `Timeout`.
- **Clock skew across replicas**: a store owns the clock (§5): the pgx store
  asks the database, the bolt store has one process, and the runner never
  compares two clocks.
- **Large queues**: the wake-time index costs a write per schedule; S3
  measures it for bolt, and `pgx`'s partial index `(name, wake_at)` serves the
  same query.
- **A long transaction** (D17): a run holds a connection and an open
  transaction until its tasks finish, so a slow task holds a snapshot and a
  pool slot. The guide says to keep tasks short and to give a long job a
  `Timeout`; M3 measures idle-in-transaction limits.
- **messages on jobs** (D16): two stores (jobs in Postgres, message content in
  bbolt) with no shared transaction; the reconcile job is the answer, and its
  rules (which side wins) belong to messages' amendment.
- **Dual writes** (F65): the package can't make an app's save and its
  `Schedule` one commit across stores, but an app that shares the store's
  database can: `pgx.Enqueue(ctx, tx, job)` (and, in v0.2, `bolt.Enqueue(tx,
  job)`) put the job in the app's transaction. They are the store's, not `Jobs`', so `Store`
  stays database-agnostic. Elsewhere the reconcile pattern and the
  idempotency key remain the answer.

## 13. Build order

[roadmap.md](roadmap.md) plans it: the core (types, `Schedule`, `Handle`,
runner, `Recorder`, labels, config, `jobsschema`) with the in-memory store and
the conformance suite; then `jobs/pgx`, the first real store, with the shared
transaction; the guide and Confab's move; v0.1.0. Then, in v0.2, `jobs/bolt`,
cron and `LISTEN/NOTIFY`; messages' own milestone (v0.5) starts once jobs
v0.1.0 is out.

## 14. What changed on 2026-12-02, and why

| Where | Was | Is | Why |
|---|---|---|---|
| Q1, D5, §5 | bolt first, pgx v0.2 | `pgx` first, bolt v0.2; an in-memory store for tests | epistemer: tasks of a run share a Postgres transaction |
| Q6, D17, §5.1 | handlers get no transaction | every task gets the run's transaction on a store that has one | the same |
| D3, D18, §4, §9 | one handler, multi-task jobs out of v0.1 | a job runs one or more tasks in order, all-or-nothing | the same: "tasks of one run" |
| Q3, D19, §6 | anchored `Every` | an option per schedule, default from `jobs.schedule.every` (default anchored) | epistemer: it should be configurable |
| D16, §8 | messages scheduling is not a job | messages' ordinary mail runs as jobs; messages depends on jobs; secret kinds stay in memory | epistemer: jobs is the engine |
| §2, §4 | none | `Job.NotAfter` and the `Expired` phase; `RetryAfter(d, err)` | messages' deadline and a provider's hint need them (D16) |
| §0.1, Q14 | "terminal" | "finished" and a vocabulary of task, job, run, phase | epistemer asked what "terminal" meant |
| F64 | messages needs `Once(key)` | not added: the idempotency key answers it | epistemer left F64 to jobs |
| §11 | spikes to do | spikes done; P1–P4 folded in; the shared transaction's load is for M2–M3 | ADR 0001, ADR 0002 |
