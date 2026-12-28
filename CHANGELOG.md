# Changelog

Each module is tagged on its own: `vX.Y.Z` for `github.com/epistemer/jobs`,
`pgx/vX.Y.Z` and `jobsschema/vX.Y.Z` for the nested modules.

## v0.3.1, pgx/v0.2.1 — 2026-12-28

### jobs

- A process that stops while a `WhenFailed` func runs no longer has the tasks run
  after all: not those of a job past its `NotAfter`, and not again those of a
  `Permanent` run (amendment A10). This needs `pgx/v0.2.0` or later.
- An error of the func that wraps `ErrLeaseLost` or `ErrCancelRequested` holds the
  run's end like any other. It dropped the end, or cancelled the job.
- A run that finishes after `Run` returned `ErrShutdownTimeout` leaves its end to the
  next process, and doesn't start the func or make its lease longer.
- The func of an expired run gets no error of an earlier run, and `Attempt` 0 each
  time. A held end of an attempt that never came back keeps the reason `lease_lost`.

### jobstest

- A cancel that lands as a run is committed as failed is refused or comes too late;
  `Commit` could say "failed" of a job that was cancelled.

### pgx

- Ending a run through `WhenFailed` takes one query less.

### storetest

- `TxWhenFailedCancelled`: what the func wrote isn't kept with a cancelled job.

## v0.3.0, pgx/v0.2.0 — 2026-12-27

### jobs

- `Jobs.WhenFailed(kind, f)` (amendment A9, additive) calls `f` when a run fails
  for good or expires, in the transaction that writes that outcome: the app's
  record and the job's end are kept together, or neither is. If `f` fails, only
  `f` is tried again, after `jobs.retry.max_backoff`.
- For store authors: `Outcome.Held`, `Claim.Ended` and `Claim.LastError`;
  `Scope.Commit` takes `Failed` and `Expired`; `Scope.Rollback` with a zero
  `Outcome` only discards. A store that wraps or implements `Store` should pass
  the new `storetest` cases before an app uses `WhenFailed` on it.

### pgx

- The above, with no change of the schema: no migration to apply.

### storetest

- `HeldOutcome`, `DiscardKeepsTheClaim`, `FailedCommitAfterCancel` and
  `TxWhenFailedTogether`.

## v0.2.0 — 2026-12-22

### jobs

- Declared kinds (amendment A7, additive): `jobs.Declare("invoice.remind")`
  returns a `Kind`, a job name as a Go value, and `HandleKind`,
  `Kind.Job(key, schedule)`, `Kind.Name()`, `Kinds()` and `LookupKind` let an
  app handle and schedule its jobs without writing the name twice.
  `CancelKind`, `GetKind` and `ListKind` (amendment A8) are `Cancel`, `Get` and
  `List` for a kind; they refuse the zero `Kind` with `ErrInvalid`, where its
  empty name in a `Filter` would list every job. A second `Declare` of a name panics. `Handle` and `Job.Name` are
  unchanged.

## v0.1.0 — 2026-12-14

Fixes from the cross-model review of 2026-12-14, each with a test that failed
on rc.1, and amendment A6.

### jobs

- A job cancelled while another runner held it is no longer run again when
  that runner dies: `Claim.CancelRequested` (A6) makes the next claim finish
  it `Cancelled`.
- After `Run` returns `ErrShutdownTimeout`, the runs it gave up on stop
  renewing their leases, so another runner can take the job over.
- A shutdown between `Claim` and `Begin` puts the run back uncounted, instead
  of spending an attempt (and failing a `MaxAttempts` 1 job).
- A task no longer starts after the run's context ended during the previous
  task.

### pgx

- `Claim` returns `cancel_requested` as `Claim.CancelRequested`.
- `pgx/` and `jobsschema/` require `jobs v0.1.0` with no replace, for the
  `pgx/v0.1.0` and `jobsschema/v0.1.0` tags.

### storetest

- `CancelSurvivesTakeover`: a cancel requested under one claim reaches the
  next claim, and a moved job drops it.

## v0.1.0-rc.1 — 2026-12-11

The first release candidate of v0.1, built to the locked
[interface](docs/interface.md) with amendments A1–A5.

### jobs

- `Job`, `Schedule` (`At`, `Every` with `Timed` and `Starting`), `Run`,
  `Task`, `Permanent`, `RetryAfter`; `Jobs` with `Handle`, `Schedule`,
  `Cancel`, `Get`, `List`, `Run` and `RunDue`.
- The runner: claims only the names it handles, renews its lease every
  `lease/3`, counts attempts at claim, backs off 30 s doubling with jitter,
  keeps an `Every` schedule across a failed run, prunes finished jobs hourly,
  and puts a run cut off by shutdown back uncounted.
- `Store` and `Scope`, the errors `errors.jobs.*` and the phase labels
  `jobs.phase.*` as i18n keys, `Recorder` events with no payload.
- `jobstest`: a clock a test moves, an in-memory store, `RunDue`, assertions,
  `RunTwice` and a `Recorder`.
- `storetest`: the conformance suite every store runs, with the
  transactional cases for a store that has transactions.

### pgx

- The PostgreSQL store: `Schema` and `Migrations` (schema 1), `New` with a
  schema check, a claim that looks before it locks (`SKIP LOCKED`), the run's
  transaction shared by its tasks and committed with the outcome, `Tx`,
  `Enqueue` in the caller's transaction, and a test clock (`WithTestClock`,
  `Follow`). Passes the suite on PostgreSQL 16; 2,000 runs with one business
  write each took 2.3 s at concurrency 8 (about 860 a second) on a local
  PostgreSQL 16.

### jobsschema

- The cfgx group `jobs` with the keys, defaults and ranges of interface §8;
  generated settings satisfy `jobs.Config`.
