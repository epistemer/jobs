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
  jobs hands every execution a stable idempotency key (§4) for exactly this.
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

The package is a library with small interfaces, as the others are: a `Store`
holds the jobs, a `Registry` maps names to handlers, a `Runner` claims and runs
them. Config is read through a getter interface and a schema fragment, as
messages' is.

## 3. Decisions

| # | Decision | By |
|---|---|---|
| D1 | A job is identified by `(name, key)`; scheduling the pair again moves it | (Claude), from Confab |
| D2 | Delivery is at-least-once; the package never promises exactly once, and hands each execution an idempotency key | (Claude) |
| D3 | A handler is `func(ctx, Execution) error`; an error retries, `jobs.Permanent(err)` stops at once | (Claude) |
| D4 | v0.1 has `At(t)` and `Every(d)` (a duration, anchored, no catch-up: Q3); a `Schedule` is a value the store persists, so cron and ISO 8601 are v0.2 variants of it | (Claude) |
| D5 | The store is an interface that owns its clock; v0.1 ships `jobs/bolt` (embedded, one process) and a conformance suite any store passes; `jobs/pgx` follows, and its claim is spiked before the interface is locked (S5) | (Claude), Q1 |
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

## 4. The model

An API sketch for the interface; names are proposals.

```go
package jobs

// A Job is one scheduled function call.
// Name and Key are [a-zA-Z0-9._:-], at most 64 and 128 bytes: they end up
// in a provider's idempotency header and in a store's index.
type Job struct {
	Name, Key   string
	Schedule    Schedule
	Payload     []byte        // optional, protobuf or opaque, at most 4 KiB
	MaxAttempts int           // total runs, the first included; 0: the runner's default
	Timeout     time.Duration // 0: none (Q7); the handler's context ends at it
}

// A Schedule is a value, not a function: the store persists it (a protobuf
// oneof), so another process or a restart can compute the next run. It is
// sealed; v0.2 adds Cron{expr, IANA zone, window} as another variant.
type Schedule struct{ /* unexported */ }
func At(t time.Time) Schedule            // once; a time in the past runs at once
func Every(d time.Duration) Schedule     // d > 0, else Schedule returns ErrInvalid

// An Execution is what a handler gets.
type Execution struct {
	Job
	Attempt     int       // 1 for the first run
	ScheduledAt time.Time // when this run was due; never changes across retries
	RunID       string    // 128 bits, made with the run (D15)
	// IdempotencyKey is stable for this run of this job across attempts
	// and across processes: "<name>/<key>/<run id>", at most 229 bytes.
	IdempotencyKey string
}

type Handler func(ctx context.Context, e Execution) error

func Permanent(err error) error // stop retrying

type Jobs struct{ /* store, registry, runner */ }

func New(s Store, cfg Config, opts ...Option) (*Jobs, error)
func (j *Jobs) Handle(name string, h Handler)
func (j *Jobs) Schedule(ctx context.Context, job Job) error   // new, moved, or ErrRunning
func (j *Jobs) Cancel(ctx context.Context, name, key string) error
func (j *Jobs) Get(ctx context.Context, name, key string) (State, error)
func (j *Jobs) List(ctx context.Context, f Filter) ([]State, error)
func (j *Jobs) Run(ctx context.Context) error     // until ctx ends; waits for the running job
func (j *Jobs) RunDue(ctx context.Context) (int, error) // for tests and one-shot commands
```

`State` carries `Name`, `Key`, `Phase` (`Queued`, `Running`, `Done`,
`Failed`, `Cancelled`), `ScheduledAt`, `AvailableAt` (when a retry or a
takeover may run it), `Attempts`, `LastError`, `Finished`. `Filter` has a
`Limit` and a `Cursor`: a list is a page. A
`Recorder` option receives an `Event` on every transition, as messages' does,
so an app builds an activity page (Confab's `/admin/activity` already shows
messages' this way).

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
- **Outcome.** `nil` → `Done` (for `Every`, `Queued` at the next tick, with a
  new run id and `Attempts` 0). An error → `Queued` at `AvailableAt = now +
  backoff(attempt)` until `MaxAttempts`, then `Failed`. A panic is recovered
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
- **Backoff** is 30 s doubling to `jobs.max_backoff` (1 h), with equal jitter,
  as messages'. With the default five attempts the longest wait is four
  minutes: the cap matters only for a larger `max_attempts`.

### 4.2 What it won't do in v0.1

No overlap policies (D6 is the only one), no pools beyond `concurrency` (a
number of handler goroutines, default 1), no multi-task jobs, no missed-run
recovery for `Every` (a job due while the process was down runs once on
return, not once per missed tick), no job history beyond the last outcome, no
admin UI (ui builds one from `List`).

## 5. Storage

The `Store` interface is small, and it owns the clock (D5): a store is built
with a `Clock`, and its methods take no `now`. A database store reads its own
time, so replicas' clocks never decide a lease; `jobstest.Clock` is how a
test moves time against any store, including a database one that is given it
as the clock to ask.

`Put(job)` (upsert by (name, key), refusing a running one, creating the run
id), `Delete`, `Get`, `List(Filter)`, `Claim(names, lease) (Execution, Token,
bool)`, `Renew(token, lease)`, `Finish(token, outcome)` (both `ErrLeaseLost`
on a stale token), `RequestCancel`, `Wait(names) (time.Duration, bool)` (how
long until the next job or lease takeover is available, **on the store's
clock**, so no runner subtracts two clocks and none can spin), and `Prune`.
Everything else is the runner's.

- **`jobs/bolt`**: protobuf records in **one primary bucket** keyed by
  `<uint16 len(name)><name><key>`, and **one index** keyed by `<uint16
  len(name)><name><wake time, sign-flipped big-endian><key>`, where the wake
  time is `AvailableAt` of a `Queued` job and the lease end of a `Running`
  one. `Claim` and `Wait` then cost `O(names × log N)` and a job is one
  bucket, not five. Terminal records go after `jobs.retention` (default 30
  days, run by the loop). One process (bbolt locks the file); right for D2's
  "one process until v1" and for apps that run a single binary. It writes
  twice per job, so it **defaults to its own file**: sharing the app's
  `*bbolt.DB` is allowed and documented, with the cost named (a jobs write
  waits behind the app's, and the other way round). `jobs/bolt` also offers
  `Enqueue(tx *bbolt.Tx, job)` for an app that shares its database, so the
  decision and the job commit together (§12).
- **`jobs/pgx`** (v0.2): Confab's table and its claim query verbatim
  (`FOR UPDATE SKIP LOCKED`), with the database's `now()`, for apps that run
  several replicas and keep their state in Postgres. A **nested module**, so
  the root doesn't need pgx. `WithTx(tx)` does for it what `Enqueue` does for
  bolt. Its claim is sketched against this interface before the lock (S5).
- A **conformance suite** in `jobs/storetest`: schedule, move, withdraw,
  claim exclusivity under concurrency (Confab's four-runners test), lease
  takeover, a stale token refused, `Finish` after a takeover, attempts
  counted at claim, a crash between claim and finish, outcome after a
  cancelled context.

## 6. Configuration

Through `jobs.Config` (getters), with a `jobsschema` nested module providing
the cfgx fragment as messages' does: `jobs.concurrency` (1), `jobs.lease`
(5 m), `jobs.max_attempts` (5, total runs, the first included),
`jobs.retry.max_backoff` (1 h), `jobs.poll` (30 s, the longest sleep when
nothing is due), `jobs.shutdown_timeout` (30 s), `jobs.retention` (30 days),
and for the bolt store its file (`jobs.bolt`) or a bucket in an existing
`*bbolt.DB` the app passes in.

cfgx settings can change while the process runs, so the brief says when each
is read: `concurrency` is read once, when `Run` starts; the others are read
each time they are used. A value that is zero or negative is the default, not
a panic. `Handle` registers a name once and only before `Run` or `RunDue`:
a duplicate name, or a call after they start, panics.

## 7. Development and tests

- `jobstest`: a `Clock`, a `Store` fake (the bolt store on a temp file), `Run`
  helpers (`RunDue`, `AssertRan`, `AssertFailed`), the conformance suite.
- Confab's tests become the package's first: a job runs once at its date;
  retry with growing delays then fails; a lease ends and another runner takes
  over; many runners, each job once; withdrawing a queued job.
- A fuzz test of the protobuf records and a crash test: kill the process
  between claim and finish and run again.
- Tests for each rule of §4.1 that a clock can reach: a stale token after a
  takeover (`Finish` refused, the second run's state untouched); a run id kept
  across retries and a takeover and new for a moved job; `Every` kept going
  after a run fails for good; a handler that kills the process stops after
  `max_attempts`, not never; shutdown leaves a cancelled handler `Queued` and
  uncounted; a panic is an error; cancelling a running job.

## 8. ui, handlers, auth, Confab

- **ui** needs nothing from jobs; an activity page is the app's table over
  `List`, with the `Recorder` for live updates. A `jobs.Labeler` (state to an
  i18n key) is published as labels data, as models' enum labels are.
- **handlers**: a route can `Schedule` or `Cancel`; there is no directive. A
  job's name is a string in code.
- **auth**: `auth.Sweep` and the tokens' expiry run on a job (`Every(1h)`,
  which keeps going when a run fails) instead of Confab's bare goroutine;
  auth keeps its own `Sweep` method.
- **messages**: scheduling a reminder is `messages.Send(...NotBefore)`, not a
  job. Jobs hold *decisions at a time* (close the call), messages hold *mail at
  a time*. A reconcile job (F65) is the place they meet.
- **Confab** moves to jobs when it is released: `internal/confab/jobs.go`
  becomes a registration, and the Postgres table is replaced by the `pgx`
  store (a migration of two tables) or the bolt store (one file), as Confab's
  replica count decides.

## 9. Out of v0.1

Cron and ISO 8601 schedules, time zones, bounded windows; overlap strategies;
multi-task jobs with failure strategies; missed-run recovery per job; pause and
resume; `jobs/pgx`; results and payload history; a job admin page (an app
builds it); distributed rate limits. zp has all of these, and each can be
added behind `Schedule`, `Store` and `Option` without changing a handler.

What v0.2's cron must say, so the persisted `Schedule` leaves room for it: it
stores an IANA zone name, not an offset; a wall-clock time that doesn't exist
(spring forward) runs once, at the end of the gap; one that happens twice
(fall back) runs once, the first time. `Every(d)` is a duration and ignores
the zone: a daily job that must stay at 03:00 is a cron job.

## 10. Open questions, each with a default

| # | Question | Default |
|---|---|---|
| Q1 | The first store: bbolt only, bbolt and pgx together, or pgx first? | bbolt in v0.1, pgx in v0.2, one conformance suite, and the interface is locked only after a sketch of `pgx`'s claim passes the same suite on paper (S5). Confab's replica question (F59) is answered by pgx, not by the package. |
| Q2 | Is "at least once, with an idempotency key" the promise, or should it offer "at most once" for jobs that are not idempotent? | At least once only; a job that must not repeat uses its key. At-most-once would lose work on a crash, which no Confab job can afford. |
| Q3 | `Every(d)`: from the last start, from the last finish, or anchored? | Anchored: `first + k·d`, the first multiple after now, so delays and an outage don't shift the phase; no catch-up (one run on return, not one per missed tick) and never overlapping (D6). |
| Q4 | Cron in v0.1? | No: v0.2, with the library epistemer picks (the hand-written parser in zp is 150 lines for ISO 8601 and a library for cron). Nothing in Confab asks for it. |
| Q5 | How long may a payload be, and what is it? | 4 KiB of opaque bytes; a job that needs more stores a reference. |
| Q6 | Does a handler get a database transaction, as zp's do? | No. The package knows no database; a handler gets a context and an `Execution`. `jobs/pgx` may offer a helper `WithTx`, in v0.2. |
| Q7 | Per-job timeout: the lease or its own? | Its own, optional (`Job.Timeout`, none by default). The lease is not a timeout: the runner renews it while the handler runs, and a lease lost cancels the context (D14). |
| Q8 | Which package owns "the call for papers is closed" state: the app, in Postgres, or cfgx's setting? | The app, in Postgres, once Confab runs two replicas (F59); jobs says so in its guide and does not decide it. |
| Q9 | Should `jobs` publish `labels/v1` for states and error keys, as models does? | Yes: `jobs.phase.<name>` and `errors.jobs.*` (D10). |
| Q10 | A reconcile job (F65) needs "every N": do v0.1's `Every` and a documented pattern suffice? | Yes, because an `Every` job keeps going when a run fails for good (§4.1). The guide shows Confab's reminder reconcile as the pattern. |
| Q11 | Name of the idempotency key's format. | `<name>/<key>/<run id>`: stable across attempts, takeovers and processes, new for each run, at most 229 bytes, readable in a provider's dashboard. |
| Q12 | Does the runner start itself in `New`, or is `Run` explicit? | Explicit `Run(ctx)`, like messages: the app owns goroutines and shutdown order (the outbox closes after both have returned). |
| Q13 | `Schedule` of a job that is running: refuse it (`ErrRunning`), or keep it as a pending replacement applied when the run ends? | Refuse. It is Confab's behaviour and one rule to document; the lease heartbeat and the release at shutdown shorten the cases where a dead process holds a job. A pending replacement is the alternative if an app's edits keep losing to long jobs. |
| Q14 | How long are terminal records kept, and does a list page? | 30 days (`jobs.retention`); `List` takes a `Limit` and a `Cursor`. |

## 11. Spikes, before the interface is locked

- **S1: the bolt store's claim under concurrency** (four goroutines, forty
  jobs, a crash between claim and finish), against Confab's Postgres result.
- **S2: the lease and shutdown**: the heartbeat keeps a long handler's job;
  a handler that stops renewing loses it to a second process after the lease,
  and its late `Finish` is refused; a handler cut off by shutdown goes back
  to `Queued`. Confab's `TestJobLeaseEnds…` as the model.
- **S3: protobuf records and the wake-time index** in bbolt: the cost of `Wait`
  and `Claim` with 100,000 queued jobs of which this runner handles a few
  names, and the writes per second the file takes beside an app's own.
- **S4: `Every` across a restart** with the clock moved forward a day: one run,
  not one per missed tick, and the phase kept.
- **S5: `jobs/pgx`'s claim on paper**: the query, the token and the database
  clock against `Store`'s methods, before the interface is locked.

Each is recorded as an ADR.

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
  measures it.
- **Dual writes** (F65): the package can't make an app's save and its
  `Schedule` one commit across stores, but an app that shares the store's
  database can: `bolt.Enqueue(tx, job)` and, later, `pgx.WithTx(tx)` put the
  job in the app's transaction. They are the store's, not `Jobs`', so `Store`
  stays database-agnostic. Elsewhere the reconcile pattern and the
  idempotency key remain the answer.
