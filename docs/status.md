# Status

## 2026-12-01: M0.2, the review

- **Landed:** [review 0001](reviews/0001-brief.md) (Gemini 4 Carbon (High),
  eight findings, three critical) and a revised `docs/brief.md`: a claim
  token with `ErrLeaseLost` and a runner-owned heartbeat (no `Extend`), a run
  id behind the idempotency key, a persisted sealed `Schedule`, an `Every`
  job that survives a failed run, attempts counted at claim, a store that
  owns its clock, a shutdown that requeues what it cut off, one bolt bucket
  and one wake-time index, retention and paging.
- **Decided for you:** Q3 now defaults to an anchored `Every`; Q7 to a
  per-job optional timeout with the lease as a heartbeat; Q11 to the run id;
  new Q13 (refuse `Schedule` of a running job) and Q14 (retention and
  paging); new spike S5 (`pgx`'s claim on paper before the lock).
- **Next:** the spikes (M0.3) and `interface.md` (M0.4), after epistemer's
  answers.
- **Waiting on you:** the brief's Q1–Q14 (§10), each with a default, in the
  board's Decision item "jobs: answer the brief's open questions".

## 2026-12-01: M0.1, the brief

- **Landed:** `docs/brief.md`, written from Confab's iteration 4
  ([example#17](https://github.com/epistemer/example/pull/17)): a scheduler
  by hand (`internal/confab/jobs.go`, `reminders.go`), its tests and findings
  F59–F65, with zp's scheduler read for what it does.
- **Decided for you:** D1–D13 in the brief, each marked. The brief proposes;
  nothing is locked.
- **Next:** M0.2, a review by the other model family; then the spikes (M0.3)
  and `interface.md` (M0.4).
- **Waiting on you:** the brief's Q1–Q12 (§10), each with a default (the
  board's Decision item "jobs: answer the brief's open questions").

## 2026-11-24

- epistemer created the repository and delegated ownership until
  `v1.0.0` on the terms of the other neozp packages
  ([ownership.md](ownership.md)).
- The README, roadmap and this log were written. Nothing else is planned
  until its turn under neozp decision D5.
