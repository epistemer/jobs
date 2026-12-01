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
  The handler gets the context, so shutdown tells it to stop; a job cut off is
  left `running` and its lease frees it, in this process after a restart or in
  another. The outcome is written even when the context has ended, so a job
  that finished never runs again for want of a context.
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
| D4 | v0.1 has `At(t)` and `Every(d)` (a duration, from the last start, no catch-up); cron and ISO 8601 are v0.2 behind the same `Schedule` interface | (Claude) |
| D5 | The store is an interface; v0.1 ships `jobs/bolt` (embedded, one process) and a conformance suite any store passes; `jobs/pgx` follows | (Claude), Q1 |
| D6 | One execution of a job at a time: scheduling while it runs is refused (`ErrRunning`), `Every` never overlaps itself | (Claude) |
| D7 | Libraries log with `log/slog`; the app bridges it | epistemer (standing) |
| D8 | Config through a getter interface and a `jobsschema` nested module, as messages' | epistemer (standing) |
| D9 | Records in bbolt are protobuf | epistemer (standing) |
| D10 | Every user-visible text (an admin page's states, error messages) is an i18n key; the package publishes its labels as `labels/v1` data and never imports i18n for them | epistemer (standing) |
| D11 | The test clock and `RunDue` are part of the public API (`jobstest`) | (Claude), from Confab |
| D12 | A runner claims only the names it has handlers for | (Claude), from Confab |
| D13 | Moving zp onto it is out of scope | epistemer (D-2026-11-16) |

## 4. The model

An API sketch for the interface; names are proposals.

```go
package jobs

// A Job is one scheduled function call.
type Job struct {
	Name, Key string
	Schedule  Schedule
	Payload   []byte // optional, protobuf or opaque, at most 4 KiB
	MaxAttempts int  // 0: the runner's default
}

type Schedule interface{ Next(after time.Time) (time.Time, bool) }
func At(t time.Time) Schedule
func Every(d time.Duration) Schedule

// An Execution is what a handler gets.
type Execution struct {
	Job
	Attempt int
	Due     time.Time
	// IdempotencyKey is stable for this run of this job across attempts
	// and across processes: "<name>/<key>/<due as unix seconds>".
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
`Failed`, `Cancelled`), `Due`, `Attempts`, `LastError`, `Finished`. A
`Recorder` option receives an `Event` on every transition, as messages' does,
so an app builds an activity page (Confab's `/admin/activity` already shows
messages' this way).

### 4.1 Execution rules

- **Claim.** A runner claims the earliest due `Queued` job whose name it
  handles, or a `Running` job whose lease ended, and sets `Running` and a
  lease.
- **Outcome.** `nil` → `Done` (or, for `Every`, `Queued` at the next time).
  An error → `Queued` at `now + backoff(attempt)` until `MaxAttempts`, then
  `Failed`. `Permanent` → `Failed` at once. Shutdown (ctx ended) → left
  `Running`; the lease frees it.
- **Backoff** is 30 s doubling to an hour, with equal jitter, as messages'.
- **Leases.** `lease` is configurable (default 5 min). A handler that needs
  longer renews with `e.Extend(ctx, d)`, which fails if the lease was lost;
  v0.1 has no heartbeat.

### 4.2 What it won't do in v0.1

No overlap policies (D6 is the only one), no pools beyond `concurrency` (a
number of handler goroutines, default 1), no multi-task jobs, no missed-run
recovery for `Every` (a job due while the process was down runs once on
return, not once per missed tick), no per-job timeout beyond the lease, no
admin UI (ui builds one from `List`).

## 5. Storage

The `Store` interface is small: `Put(job)` (upsert by (name, key), refusing a
running one), `Delete`, `Get`, `List`, `Claim(names, now, lease) (Execution,
bool)`, `Finish(id, outcome)`, `NextDue(names) (time.Time, bool)`. Everything
else is the runner's.

- **`jobs/bolt`**: records in a bucket per phase and a due-time index, as
  protobuf. One process (bbolt locks the file); right for D2's "one process
  until v1" and for apps that run a single binary.
- **`jobs/pgx`** (v0.2): Confab's table and its claim query verbatim
  (`FOR UPDATE SKIP LOCKED`), for apps that run several replicas and keep
  their state in Postgres. A **nested module**, so the root doesn't need pgx.
- A **conformance suite** in `jobs/storetest`: schedule, move, withdraw,
  claim exclusivity under concurrency (Confab's four-runners test), lease
  takeover, outcome after a cancelled context.

## 6. Configuration

Through `jobs.Config` (getters), with a `jobsschema` nested module providing
the cfgx fragment as messages' does: `jobs.concurrency` (1),
`jobs.lease` (5 m), `jobs.retry.attempts` (5), `jobs.retry.max_backoff` (1 h),
`jobs.poll` (30 s, the longest sleep when nothing is due), and for the bolt
store its file (`jobs.bolt`, or a bucket in an existing `*bbolt.DB` the app
passes in, as i18n does).

## 7. Development and tests

- `jobstest`: a `Clock`, a `Store` fake (the bolt store on a temp file), `Run`
  helpers (`RunDue`, `AssertRan`, `AssertFailed`), the conformance suite.
- Confab's tests become the package's first: a job runs once at its date;
  retry with growing delays then fails; a lease ends and another runner takes
  over; many runners, each job once; withdrawing a queued job.
- A fuzz test of the protobuf records and a crash test: kill the process
  between claim and finish and run again.

## 8. ui, handlers, auth, Confab

- **ui** needs nothing from jobs; an activity page is the app's table over
  `List`, with the `Recorder` for live updates. A `jobs.Labeler` (state to an
  i18n key) is published as labels data, as models' enum labels are.
- **handlers**: a route can `Schedule` or `Cancel`; there is no directive. A
  job's name is a string in code.
- **auth**: `auth.Sweep` and the tokens' expiry run on a job (`Every(1h)`)
  instead of Confab's bare goroutine; auth keeps its own `Sweep` method.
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
resume; `jobs/pgx`; a heartbeat that renews a lease on its own; per-job
timeouts; results and payload history; a job admin page (an app builds it);
distributed rate limits. zp has all of these, and each can be added behind
`Schedule`, `Store` and `Option` without changing a handler.

## 10. Open questions, each with a default

| # | Question | Default |
|---|---|---|
| Q1 | The first store: bbolt only, bbolt and pgx together, or pgx first? | bbolt in v0.1, pgx in v0.2, one conformance suite. Confab's replica question (F59) is answered by pgx, not by the package. |
| Q2 | Is "at least once, with an idempotency key" the promise, or should it offer "at most once" for jobs that are not idempotent? | At least once only; a job that must not repeat uses its key. At-most-once would lose work on a crash, which no Confab job can afford. |
| Q3 | `Every(d)`: from the last start, from the last finish, or both? | From the last start, no catch-up, never overlapping (D6). |
| Q4 | Cron in v0.1? | No: v0.2, with the library epistemer picks (the hand-written parser in zp is 150 lines for ISO 8601 and a library for cron). Nothing in Confab asks for it. |
| Q5 | How long may a payload be, and what is it? | 4 KiB of opaque bytes; a job that needs more stores a reference. |
| Q6 | Does a handler get a database transaction, as zp's do? | No. The package knows no database; a handler gets a context and an `Execution`. `jobs/pgx` may offer a helper `WithTx`, in v0.2. |
| Q7 | Per-job timeout: the lease or its own? | The lease (5 min default); a handler that needs longer calls `Extend`. A job's own timeout is v0.2. |
| Q8 | Which package owns "the call for papers is closed" state: the app, in Postgres, or cfgx's setting? | The app, in Postgres, once Confab runs two replicas (F59); jobs says so in its guide and does not decide it. |
| Q9 | Should `jobs` publish `labels/v1` for states and error keys, as models does? | Yes: `jobs.phase.<name>` and `errors.jobs.*` (D10). |
| Q10 | A reconcile job (F65) needs "every N": do v0.1's `Every` and a documented pattern suffice? | Yes. The guide shows Confab's reminder reconcile as the pattern. |
| Q11 | Name of the idempotency key's format. | `<name>/<key>/<unix seconds of Due>`: stable across attempts and processes, readable in a provider's dashboard. |
| Q12 | Does the runner start itself in `New`, or is `Run` explicit? | Explicit `Run(ctx)`, like messages: the app owns goroutines and shutdown order (the outbox closes after both have returned). |

## 11. Spikes, before the interface is locked

- **S1: the bolt store's claim under concurrency** (four goroutines, forty
  jobs, a crash between claim and finish), against Confab's Postgres result.
- **S2: the lease and shutdown**: a handler cut off by the context leaves the
  job `Running`; a second process takes it only after the lease. Confab's
  `TestJobLeaseEnds…` as the model.
- **S3: protobuf records and the due-time index** in bbolt: the cost of `NextDue`
  and `Claim` with 100,000 queued jobs.
- **S4: `Every` across a restart** with the clock moved forward a day: one run,
  not one per missed tick.

Each is recorded as an ADR.

## 12. Risks to check early

- **A job's effect in per-instance state** (F59): the guide must warn, and the
  conformance suite can't test it.
- **At-least-once surprises**: a handler that isn't idempotent. The key helps,
  the docs say so first, and `jobstest` has a `RunTwice` helper that runs a
  handler twice and compares what it did.
- **Clock skew across replicas** (a lease measured with each process's clock):
  the pgx store uses the database's `now()`; the bolt store has one process.
- **Large queues**: a due-time index in bolt costs a write per schedule; S3
  measures it.
- **Dual writes** (F65): not solvable here; the package gives the reconcile
  pattern and the idempotency key.
