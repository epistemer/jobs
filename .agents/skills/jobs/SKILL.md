---
name: jobs
description: How to use jobs (github.com/epistemer/jobs), neozp's background-job package, which runs work later than the request that asked for it or on a schedule, at least once, one process claiming each job under a lease, with commits fenced by it. Use it when wiring a runner into an app (jobs.New, Config, the jobsschema cfgx group, HandleKind, Handle, Run, RunDue, WithRecorder, WithLogger), declaring job kinds once and registering tasks (Declare, Kind, Kinds, LookupKind), scheduling, moving or cancelling jobs (Kind.Job, Job, At, Every with Timed and Starting, Schedule, CancelKind, GetKind, ListKind, Cancel, Get, List, Filter, State, Phase, PhaseLabel), writing tasks that may run twice (Run.IdempotencyKey, the shared transaction pgx.Tx, Timeout, NotAfter), failing or retrying (Permanent, RetryAfter, MaxAttempts, the errors.jobs.* errors), saying what a final failure does to the app's own record (WhenFailed), enqueuing a job in the app's own PostgreSQL transaction (jobs/pgx: New, Schema, Migrations, Enqueue, Tx), building an activity page from List and the Recorder's Events, testing with jobstest (NewClock, NewStore, RunDue, AssertRan, AssertFailed, AssertPhase, RunTwice, Recorder) and pgx.WithTestClock/Follow, or writing a store of one's own against storetest.Run.
---

# Using jobs

Written for **jobs v0.3.1**, with `pgx/v0.2.1` and `jobsschema/v0.1.0`: the
locked interface plus amendments A1–A10 (A6: a cancel survives the death of the
runner that held the job; A7 and A8, new in v0.2.0: declared kinds; A9, new in
v0.3.0: `WhenFailed`; A10, v0.3.1: a stop can't undo a run's end). Look at the version in
the app's go.mod; if it's newer, read the repo's CHANGELOG.md. The source is
https://github.com/epistemer/jobs; docs/interface.md is the full contract
(locked) and docs/guide.md the how-to. Load the `errors` and `i18n` skills
too, and `cfgx` for `jobsschema`.

Release tags this skill is written for: `v0.1.0`, `v0.2.0`, `v0.3.0`, `v0.3.1`, `jobsschema/v0.1.0`, `pgx/v0.1.0`, `pgx/v0.2.0`, `pgx/v0.2.1`.

## The model

- A **task** is a plain Go func, `func(context.Context, jobs.Run) error`, registered under
  a job **name**. A **job** is the stored record `(Name, Key)` saying which
  name's tasks run, when, and with what `Payload`. A **run** is one execution
  of those tasks, in order; the first error stops it.
- `(Name, Key)` identifies a job: scheduling the same pair again **moves** it
  (a new run id); `Cancel` withdraws it. One run of a job at a time.
- **At least once.** A crash, a lost lease or an error runs a run again. Every
  task must be safe to repeat; `Run.IdempotencyKey` (`<name>/<key>/<run id>`)
  is the same for every attempt of one run, in every process.
- **On `pgx` a run's tasks share one transaction** (`pgx.Tx(ctx)`), which
  commits together with the outcome. A failed run, or one whose lease another
  process took, rolls back everything its tasks wrote.
- A runner claims only the names it `Handle`s, renews its own lease every
  `lease/3`, counts attempts at claim, backs off 30 s doubling with jitter up
  to `jobs.retry.max_backoff`, and prunes finished jobs hourly.
- Phases: `Queued`, `Running` (live); `Done`, `Failed`, `Cancelled`, `Expired`
  (finished, `p.Finished()`). An `Every` job goes back to `Queued` after each
  run, whether it succeeded or failed for good.

## Names: declare once

Declare each kind of job once, at package level, and use its identifier
everywhere, so a typo is a compile error, not a job nobody claims:

```go
var (
	InvoiceClose       = jobs.Declare("invoice.close")
	RemindersReconcile = jobs.Declare("reminders.reconcile")
	ReportSend         = jobs.Declare("report.send")
)

const keyAll = "all" // the key of a job that exists once
```

- A `jobs.Kind` goes to `j.HandleKind`, `j.CancelKind`, `j.GetKind` and
  `j.ListKind`, and `kind.Job(key, schedule)` makes its job. All refuse the
  zero `Kind` (one never set, or `LookupKind`'s with `false`): `HandleKind` panics, the others (and `Schedule`
  of its job) are `ErrInvalid`.
- `Declare` panics on a bad name or a second `Declare` of it, so never call it
  in a function or a test's body: `go test -count=2` would panic.
- `jobs.Kinds()` lists the declared kinds; `jobs.LookupKind(name)` finds the
  one a `Run`, an `Event` or a query string names, with `false` for none.
- `Handle`, `Cancel`, `Get`, `Job.Name` and `Filter.Name` still take the name
  as a string, for a name that isn't declared. Don't pass them
  `kind.Name()`: an unset kind's is `""`, and `Filter{Name: ""}` lists **every**
  job. The two share one set of names, but `Kinds` and `LookupKind` don't know
  a name only `Handle` was given.
- `Declare` keeps names apart within one process: apps that share a table
  give their kinds a prefix each.
- Names are `[a-zA-Z0-9._:-]`, 1–64 bytes; keys the same, 1–128 bytes. A bad
  one is `ErrInvalid` from `Schedule`, a panic from `Handle`.
- Names are stored in the table: renaming one orphans the jobs already
  scheduled under the old name. Treat them as permanent.
- Use jobs' own typed values and named constants, not their strings: `jobs.Done`, not `"done"`
  (`jobs.ParsePhase` reads one back); `jobs.ReasonTimeout`, not `"timeout"`;
  `jobs.AfterFinish`, not `"after_finish"`.

## Wiring

```go
// schema: var Jobs = jobsschema.Group(); var Serve = dsl.Command("Serve").Uses(Jobs, …)
// Apply jobspgx.Schema (or the files of jobspgx.Migrations) with the app's migration tool first.
store, err := jobspgx.New(pool) // jobs.ErrSchema if the schema is missing or older
if err != nil {
	return err
}
j, err := jobs.New(store, cfg,  // cfg: the generated *settings.Serve, which satisfies jobs.Config
	jobs.WithRecorder(onJobEvent), // optional: every transition, synchronously; must not block
	jobs.WithLogger(log),          // optional: else slog.Default()
)
if err != nil {
	return err
}
j.HandleKind(InvoiceClose, closeInvoice, mailReceipt) // one task or more, run in order
j.HandleKind(RemindersReconcile, reconcileReminders)
go func() { errc <- j.Run(ctx) }() // after ctx ends, waits up to jobs.shutdown_timeout for running tasks
```

- Import the store as `jobspgx "github.com/epistemer/jobs/pgx"`: its package
  name is `pgx`, the same as `github.com/jackc/pgx/v5`.
- **Register every kind before `Run` or `RunDue`**; `HandleKind` or `Handle`
  after either panics, as does a duplicate name or a nil task. `Run` twice is
  `ErrAlreadyRunning`.
- `cfg` may be nil: every default of the settings table (`jobs.Default*`). A
  zero or negative setting at run time is its default.
- When `ctx` ends, `Run` waits up to `jobs.shutdown_timeout` for running
  tasks. A task that finishes in that time commits as usual; one cut off by
  shutdown (it returns the context's error) goes back to `Queued`, its
  attempt not counted. If one outlives the wait, `Run` returns `ErrShutdownTimeout`
  and that job stays `Running` until its lease expires; another process
  then claims it, and that attempt counts.
- Two apps can share the table: each claims only the names it handles. A
  scheduled name nobody handles is never claimed.
- Settings (`jobs.*`): `concurrency` (1, read when `Run` starts), `lease`
  (5m), `max_attempts` (5), `retry.max_backoff` (1h), `poll` (30s),
  `shutdown_timeout` (30s), `retention` (720h), `schedule.every` (`anchored`;
  `Jobs.Schedule` stores it with the job; a job `pgx.Enqueue` writes without
  `jobs.Timed` reads it when it runs). Size the pool for
  `concurrency` plus the heartbeats.

## Scheduling

```go
if err := j.Schedule(ctx, InvoiceClose.Job(invoiceID, jobs.At(dueAt))); err != nil {
	return err
}
if err := j.Schedule(ctx, RemindersReconcile.Job(keyAll, jobs.Every(15*time.Minute))); err != nil {
	return err
}
report := ReportSend.Job(reportID, jobs.At(at))
report.Payload = payload         // opaque, at most jobs.MaxPayload (4 KiB): ErrPayloadTooLarge
report.MaxAttempts = 3           // 0: jobs.max_attempts
report.Timeout = 2 * time.Minute // the tasks' context ends at it; a retry unless made Permanent
report.NotAfter = deadline       // an unstarted run past it is Expired, not Failed
return j.Schedule(ctx, report)
```

- `At(t)` runs once; a time in the past runs at once. `Every(d)` needs
  `d > 0`; its first run is at the `Schedule` call unless `Starting(t)` sets
  it (and the anchor). `Timed(jobs.AfterStart)` or `Timed(jobs.AfterFinish)`
  overrides `jobs.schedule.every` (default `Anchored`: first + k·d, with no
  catch-up after an outage: one run, then the grid).
- `Schedule` of a running job is `ErrRunning`. In a reconcile loop that's
  usually fine: `if err != nil && !errors.Is(err, jobs.ErrRunning)`.
- `CancelKind` withdraws a queued job or ends a running one's context (outcome
  `Cancelled`; an `Every` job isn't queued again); `ErrNotFound` if none.
- **In the same transaction as the change that caused it**:
  `jobspgx.Enqueue(ctx, tx, InvoiceClose.Job(id, jobs.At(dueAt)))` with the
  app's own `pgx.Tx`, then `tx.Commit`. The job exists if and only if the
  change committed; a runner sees it at its next poll (`jobs.poll`).
- Inside a task on pgx, `j.Schedule` and `j.CancelKind` with the task's `ctx` run
  in the run's transaction (A3), so they commit or roll back with the run.
- Payloads are bytes: encode them in one app function per job and decode in
  its task. Never log a payload; jobs never does.

## Writing tasks

```go
func closeInvoice(ctx context.Context, r jobs.Run) error {
	tx, ok := jobspgx.Tx(ctx) // the run's transaction; write through it, not the pool
	if !ok {
		return jobs.Permanent(errNoTx) // not on the pgx store: jobstest's has none
	}
	if err := markClosed(ctx, tx, r.Key); err != nil {
		return err // retried with backoff
	}
	err := provider.Charge(ctx, r.Key, provider.IdempotencyKey(r.IdempotencyKey))
	var rl *provider.RateLimited
	switch {
	case errors.As(err, &rl):
		return jobs.RetryAfter(rl.Wait, err) // no sooner than the provider says
	case errors.Is(err, provider.ErrDeclined):
		return jobs.Permanent(err) // fail the run now
	}
	return err
}
```

- `Run` embeds the `Job` (`r.Name`, `r.Key`, `r.Payload`) and adds `ID`,
  `Attempt` (1 first), `Task` (1-based) and `ScheduledAt` (fixed across
  attempts).
- The tasks' `ctx` ends on a lost lease, the `Timeout`, a `Cancel` or
  shutdown: pass it to everything that waits. A task that returns
  `ctx.Err()` because of shutdown spends no attempt.
- A task may keep running up to `lease/3` after another process took over.
  On pgx its writes can't commit; outside the database the idempotency key
  is the answer.
- A panic is recovered as an error: its stack to the log, its message to
  `LastError`.
- When the change and the job can't share a transaction, schedule an `Every`
  **reconcile** job that makes them agree and is safe to repeat.
- Keep a job's effect where every replica sees it (the database), not in one
  process's memory or local file.

## When a run fails for good

A record the job works on ("being sent") must learn that the job gave up. Say it
once per kind, after its `HandleKind`:

```go
j.HandleKind(ReportSend, sendReport) // sets the report to "sent"
j.WhenFailed(ReportSend, func(ctx context.Context, r jobs.Run, s jobs.State) error {
	tx, ok := jobspgx.Tx(ctx) // the transaction that also writes the job's end
	if !ok {
		return errNoTx
	}
	return markNotSent(ctx, tx, r.Key, s.LastError)
})
```

- Called when the last attempt failed, on `Permanent`, when the last attempt never
  came back, and when `NotAfter` passed before the start: `s.Phase` is
  `jobs.Failed` or `jobs.Expired`, `s.LastError` why (empty for `Expired`). Not for
  an attempt that is tried again, and **not for a cancelled job**: change the
  record where you call `CancelKind`.
- On pgx the func's writes and the job's end are one commit, both or neither. The
  attempt's own writes are rolled back before.
- If the func fails or panics, the job stays `Queued` with its `LastError`, and
  after `jobs.retry.max_backoff` only the func is called again, never the tasks.
  The same after a process that stopped while the func ran.
- It needs `pgx/v0.2.0` or later: on `pgx/v0.1.0` it isn't called for every end.
  Return its errors; don't log and return nil, or the record is never changed.
- To send something from it, schedule another job with its `ctx`: that joins the
  transaction. It can't schedule its own job (`ErrRunning`).
- An `Every` job's is called for each run that fails for good.
- It panics at start for a kind not yet given to `HandleKind`, twice for a kind,
  or after `Run` or `RunDue` began. It needs `pgx/v0.2.0`: on `pgx/v0.1.0` a func
  that fails isn't tried again.
- Don't use the `Recorder` for this: it runs outside every transaction, and a stop
  between the two leaves the record wrong for good.

## Showing jobs

```go
page, next, err := j.ListKind(ctx, InvoiceClose, jobs.Filter{Phases: []jobs.Phase{jobs.Failed}})
if err != nil {
	return err
}
for _, st := range page {
	show(st) // st.Phase, st.Attempts, st.LastError, st.ScheduledAt, st.AvailableAt, st.Finished
}
link(next) // the Cursor of the page after, "" after the last
```

```templ
{ jobs.PhaseLabel(st.Phase).T(ctx) } // key jobs.phase.<name>, translatable
```

- `ListKind` sets the name itself: leave `Filter.Name` empty, since another
  kind's name in it is `ErrInvalid`.
- `j.List(ctx, jobs.Filter{})` pages through every kind's jobs, for a page of
  all of them.
- `Filter.Limit` 0 is 50, at most 500; pass `next` as `Cursor`, `""` after the
  last page. `GetKind` is `ErrNotFound` for a missing job.
- `Event` (from `WithRecorder`) carries `Name`, `Key`, `RunID`, `Phase`,
  `Attempt`, the failing `Task` and a `Reason` (`jobs.ReasonTransient`,
  `ReasonPermanent`, `ReasonLeaseLost`, `ReasonTimeout`, `ReasonCancelled`,
  `ReasonExpired`, `ReasonShutdown`); never the payload or error text.
- `LastError` is shown to staff: **never put a secret in a task's error.**

## Errors

Every error is an `errors.Key` under `errors.jobs.` with a kind; answer them
as the errors skill shows. Compare with `errors.Is(err, jobs.ErrX)`.

| Error | When |
|---|---|
| `ErrNotFound` (404) | `GetKind`, `Get`, `CancelKind`, `Cancel` on a missing job |
| `ErrRunning` (409) | `Schedule` of a running job |
| `ErrInvalid`, `ErrPayloadTooLarge` (400) | the zero kind, `ListKind` with another kind's `Filter.Name`, a bad name, key, schedule, `Timeout`, `MaxAttempts`, payload |
| `ErrAlreadyRunning` (409) | `Run` twice on one `Jobs` |
| `ErrShutdownTimeout`, `ErrSchema` (503) | shutdown overran; `pgx.New` found no or an old schema |
| `ErrLeaseLost`, `ErrCancelRequested` (409) | for store authors: a stale token, a cancel from elsewhere |

## Testing

```go
clock := jobstest.NewClock(start)
var rec jobstest.Recorder // rec.Events() after the runs
j, err := jobs.New(jobstest.NewStore(clock), nil, jobs.WithRecorder(rec.Record)) // the store is the clock
if err != nil {
	t.Fatal(err)
}
j.HandleKind(ReportSend, sendReport) // a task that needs no transaction
if err := j.Schedule(ctx, ReportSend.Job("r-1", jobs.At(start.Add(24*time.Hour)))); err != nil {
	t.Fatal(err)
}
clock.Advance(24 * time.Hour)
jobstest.RunDue(t, j) // runs what is due, never sleeps; fails the test on error
jobstest.AssertRan(t, j, ReportSend.Name(), "r-1")
```

The other checks, each on a job of its own:

| Call | On |
|---|---|
| `jobstest.AssertFailed(t, j, name, key, "declined")` | a run that failed for good, its error holding that text |
| `jobstest.AssertPhase(t, j, name, key, jobs.Expired)` | any phase; `Expired` needs a job with a `NotAfter` that passed before it ran |
| `jobstest.RunTwice(t, j, name, key, func() any { return mailer.Sent() })` | a job that is due and hasn't run: call it in place of `RunDue` |

- `RunTwice` runs a due job's tasks twice in one run, as after a crash, and
  fails if `effects` reads two different values. Both attempts share one
  scope, so `effects` sees what was done outside the store's transaction.
- `jobstest.NewStore` has no transactions: test a task that uses
  `jobspgx.Tx`, and the rollback behaviour, on pgx. Build the store `jobspgx.New(pool, jobspgx.WithTestClock())`, call
  `store.Follow(clock)` (check its error), so `jobs_now()` moves with
  `clock.Advance`, and pass `jobs.WithClock(clock)` to `jobs.New`: the pgx
  store has no `Now`, so `Jobs` would otherwise stamp events and prune by
  the system clock.
- A store of one's own runs `storetest.Run(t, func(t *testing.T, c
  *jobstest.Clock) jobs.Store { … })`; a transactional one also runs the
  transactional cases. Store authors use `Job.Validate`, `NewRunID`,
  `IdempotencyKey`, `RestoreSchedule`, `Schedule.Next` and its binary form.

## Pitfalls

- A string literal for a job name, a phase or a reason at a call site: one
  typo and the job is never claimed or never matched. Declare once (above).
- Writing through the pool instead of `jobspgx.Tx(ctx)` in a task: those
  writes commit even when the run fails, and run again on retry.
- A job that waits on the network without a `Timeout`: the heartbeat keeps a
  hung task's lease for ever. On pgx a run also holds a connection and an
  open transaction for its whole length; keep tasks short, split long work
  into several jobs with their own keys.
- Expecting exactly once: it's at least once. Use the idempotency key for
  anything outside the database.
- Changing `jobs.schedule.every` later doesn't move jobs already scheduled
  through `Jobs.Schedule`: the timing is stored with each job. A job
  `pgx.Enqueue` wrote without `jobs.Timed` stores none, and follows the new
  setting.
- `pgx.Enqueue`d jobs wait for the next poll (up to `jobs.poll`); there is no
  `LISTEN/NOTIFY` yet.
- Not in v0.3.0: cron and time zones, the bbolt store, pause and resume,
  overlap strategies, per-task timeouts, a ready-made admin page (build it
  from `List` and the `Recorder`).
- Known and left for later (docs/status.md): a cancel landing while a fast
  task commits can give `Cancelled` with a `Done` event; `Cancel` or
  `Schedule` inside a task signals before the transaction commits.

## Working with Gemini (agy)

agy reads workspace skills from `.agents/skills/`, so this file has an
identical copy at `.agents/skills/jobs/SKILL.md`, and the repository's
`GEMINI.md` tells Gemini to read it. When you brief Gemini on jobs code, name
that path and ask it to read the file first; don't paste the file into the
brief.

## Keeping this skill current

This file lives in jobs's repository at `.claude/skills/jobs/SKILL.md`
(https://github.com/epistemer/jobs), with an identical copy for agy at
`.agents/skills/jobs/SKILL.md`. When the exported API changes, update this file
in the same pull request and copy it over the `.agents` copy. When you
prepare a release, bump the "Written for" line and add the new tag to the
line "Release tags this skill is written for:". CI (neozp's
`tools/agents/check`) fails when the copies differ, when the API changed but
this file didn't, and when a release or a pushed tag isn't on that line. Apps vendor
it with neozp's `tools/skills/sync`.
