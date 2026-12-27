# Guide

How to run background work with jobs: a job runs later than the request that
asked for it, or on a schedule, at least once and never in two processes at a
time. The contract is [interface.md](interface.md); this page is how to use it
well.

## Set up

```go
// With cfgx: var Jobs = jobsschema.Group(); var Serve = dsl.Command("Serve").Uses(Jobs)
// Apply pgx.Schema (or the files of pgx.Migrations) with your migration tool first.
store, err := pgx.New(pool)
j, err := jobs.New(store, settings) // settings satisfies jobs.Config
j.HandleKind(CloseInvoice, closeInvoice)
j.HandleKind(ReconcileReminders, reconcileReminders)
go j.Run(ctx) // returns when ctx ends and the running tasks return
```

Declare each kind of job once, at package level, beside the code that
schedules it, and name it by that value everywhere: a misspelt kind doesn't
compile, and `jobs.Kinds()` lists them all at run time.

```go
var (
	CloseInvoice       = jobs.Declare("invoice.close")
	ReconcileReminders = jobs.Declare("reminders.reconcile")
)
```

`Declare` panics on a name declared twice, so call it at package level only, in
tests too: one in a test's body panics when the test runs again in the same
process (`go test -count=2`).

Register every kind before `Run`; a runner claims only the names it handles,
so two apps can share one table. `Declare` keeps names apart within one
process only: apps that share a table give their kinds a prefix each, or one
runs the other's jobs. `Handle` with a string and `HandleKind` share the same
names, and `Kinds()` and `LookupKind` don't know a name only `Handle` was
given.

Schedule a job by its kind and key. Scheduling the same pair again moves it;
`CancelKind` withdraws it, `GetKind` reads it and `ListKind` pages through a
kind's jobs.

```go
j.Schedule(ctx, CloseInvoice.Job(invoiceID, jobs.At(dueAt)))
j.Schedule(ctx, ReconcileReminders.Job("all", jobs.Every(15*time.Minute)))
j.CancelKind(ctx, CloseInvoice, invoiceID)
page, next, err := j.ListKind(ctx, CloseInvoice, jobs.Filter{Phases: []jobs.Phase{jobs.Failed}})
```

Each refuses a `Kind` that was never set, or that `LookupKind` didn't find,
with `ErrInvalid`. `Cancel`, `Get` and `List` take the name as text, for a name
that isn't declared; there, an empty `Filter.Name` lists every job.

To schedule a job in the same transaction as the change that caused it, use
the store's `Enqueue` with your own transaction: the job exists if and only if
the change committed. A runner sees it at its next poll (`jobs.poll`).

```go
tx, _ := pool.Begin(ctx)
// … insert the invoice …
pgx.Enqueue(ctx, tx, CloseInvoice.Job(invoiceID, jobs.At(dueAt)))
tx.Commit(ctx)
```

## Write tasks that may run twice

A run happens **at least once**: a crash, a lost lease or an error runs it
again. Every task must be safe to repeat.

- **In the database, on pgx**, nothing more is needed: a run's tasks share one
  transaction, `pgx.Tx(ctx)`, which commits with the run's outcome. A failed
  run, or one whose lease another process took over, rolls back everything
  its tasks wrote. Write through that transaction, not through the pool.
- **Outside the database** (an email, a payment provider, a webhook), pass
  `r.IdempotencyKey` to the other side. It is the same for every attempt of
  one run, in every process, and new for each run of an `Every` job.

`jobstest.RunTwice` runs a job's tasks twice in one run, so a test can check
that the second time changes nothing.

## The lease-loss window

A runner renews its lease every `lease/3` while the tasks run. If the process
stalls (a long GC pause, a frozen VM) past the lease, another process takes
the job over. The first process learns it at its next renewal and cancels its
tasks, so **a task may keep running for up to `lease/3` after another process
started the same run**. On pgx its database writes cannot commit; outside the
database the idempotency key is the answer.

## Hung tasks and long transactions

The heartbeat keeps a hung task's lease for ever, so give any job that waits
on the network a `Timeout`. On pgx a run also holds a pool connection and an
open transaction for its whole duration: a slow task holds a snapshot that
stops vacuum, and counts against `idle_in_transaction_session_timeout` if
your Postgres sets one. Keep tasks short; split long work into several jobs,
each with its own key; and size the pool for `jobs.concurrency` plus the
heartbeats (each renewal borrows a connection for a moment).

## Keep a job's effect where every process sees it

The job table is shared by every replica, so the state a job changes must be
too. A job that writes to one instance's memory or local file (a settings
cache, a local bbolt file) changes only the replica that ran it: the others
never see it. Put that state in the database the job's transaction writes,
or have every replica read it from there.

## Reconcile instead of trusting two writes

When the change and the job can't share a transaction (they live in two
stores, or the work started before the job existed), schedule a reconcile job
that makes the two agree and is safe to repeat:

```go
var SendReminder = jobs.Declare("reminders.send") // at package level

// Every 15 minutes, make the reminders match the talks' states.
j.HandleKind(ReconcileReminders, func(ctx context.Context, r jobs.Run) error {
	talks, err := talksNeedingReminder(ctx)
	if err != nil {
		return err
	}
	for _, t := range talks {
		err := j.Schedule(ctx, SendReminder.Job(t.ID, jobs.At(t.RemindAt)))
		if err != nil && !errors.Is(err, jobs.ErrRunning) { // running now: it is already being sent
			return err
		}
	}
	return nil
})
j.Schedule(ctx, ReconcileReminders.Job("all", jobs.Every(15*time.Minute)))
```

## Errors, retries and outcomes

Return `nil` for done. Any other error retries after 30 s, doubling up to
`jobs.retry.max_backoff`, until `MaxAttempts`; then the run fails and its last
error stays in `State.LastError`. Wrap an error with `jobs.Permanent` to fail
at once, or `jobs.RetryAfter(d, err)` to wait at least `d` (a provider's
`Retry-After`). An `Every` job whose run fails keeps its schedule.

### Say what a failure means to your record

A record that a job works on ("the mail is being sent") has to learn that the job
gave up. `WhenFailed` says it once per kind, right after `HandleKind`:

```go
j.HandleKind(SendInvoice, sendInvoice) // sets the invoice to "sent"
j.WhenFailed(SendInvoice, func(ctx context.Context, r jobs.Run, s jobs.State) error {
	tx, ok := pgx.Tx(ctx) // the transaction that also writes the job's end
	if !ok {
		return errors.New("no transaction")
	}
	_, err := tx.Exec(ctx, "UPDATE invoices SET mail = 'not sent', why = $2 WHERE id = $1", r.Key, s.LastError)
	return err
})
```

- It is called when the last attempt failed, on `Permanent`, when the last attempt
  never came back, and when `NotAfter` passed first (`s.Phase` is `jobs.Expired`).
- On pgx the record and the job's end are one commit. If your func fails, neither
  is written: the job stays `Queued` with its error, and only your func is tried
  again after `jobs.retry.max_backoff`. A process that stops while your func runs
  leaves it to the next one, and the tasks don't run again.
- It needs `pgx/v0.2.0` or later, or a store of your own that passes `storetest`.
- It isn't called for a job you cancel: change the record where you cancel.
- What it does outside the database may happen twice. To send something from it,
  schedule another job: `j.Schedule(ctx, ...)` joins the same transaction.

Error text is shown on an activity page that staff read, so never put a
secret in an error. Payloads never reach logs or events.

## Testing

```go
clock := jobstest.NewClock(start)
store := jobstest.NewStore(clock)
j, _ := jobs.New(store, settings, jobs.WithClock(clock))
j.HandleKind(CloseInvoice, closeInvoice)
j.Schedule(ctx, CloseInvoice.Job(invoiceID, jobs.At(start.Add(time.Hour))))
clock.Advance(24 * time.Hour)
jobstest.RunDue(t, j)
jobstest.AssertRan(t, j, CloseInvoice.Name(), invoiceID)
```

A store of your own passes `storetest.Run`, the suite every store runs. A pgx
store built `pgx.WithTestClock()` follows a `jobstest.Clock` through
`store.Follow(clock)`.
