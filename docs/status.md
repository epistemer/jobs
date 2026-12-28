# Status

## 2026-12-27: the review of WhenFailed (A10)

- **Reviewed** by Gemini Neon (High): nothing held the release of v0.3.0, and ten
  points were left for later. All ten are true and fixed, each of the runner's with
  a test that failed before.
- **The two that matter:** a stop while the func runs had the tasks run after all,
  and an error of the func could pass for the store's and cancel the job. No job was
  lost by either. In the first the job ran late or twice; in the second the app's
  record wasn't told.
- **How they got in:** A9 took the few milliseconds between a claim and its end, in
  which a stop always meant "run again", and put a func of up to 30 seconds in
  there. And `errors.Is` was asked about one error that came from two places.
- **Why nothing caught them:** each rule of A9 was tested by taking it out, and
  these weren't rules yet. No test stopped the process inside the func, and every
  func in the tests failed with an error of its own making. Both are tests now.
- **Left as it is:** the reason of a held end isn't stored, so a timeout, or a
  `Permanent` last attempt, is told as `transient` in the `Event`. It would take a
  column, for a word in a log.
- **Next:** the other family's look, the merge, then `v0.3.1` and `pgx/v0.2.1`.

## 2026-12-26: what a failure means to the app's record (A9)

- **Asked by you:** operations outside the database "specify what to do in a
  case of failure". You locked the design the same day (models'
  [saga.md](https://github.com/epistemer/models/pull/40), section 2).
- **Landed** (pull request, not merged): `Jobs.WhenFailed`, additive, in the
  runner, both stores and the store suite.
- **Decided for you (defaults):**
  - A func that fails is tried again without the tasks: a `Permanent` run stays
    stopped, and a job past its `NotAfter` never runs late.
  - No new column in `jobs/pgx`, so an app has no migration to apply: a negative
    `max_attempts` marks a run that is over and waits for its end.
  - `WhenFailed` before `HandleKind` panics: a kind this process doesn't run would
    never call it.
  - Not called for a cancelled job, since the app itself cancels it.
- **Checked:** each rule was taken out once, and a test failed each time. The new
  runner was also run on `pgx/v0.1.0`: the func and the job's end are one commit
  there too, but a func that fails isn't tried again.
- **Next:** the review by the other model family, the merge, then the tag `v0.3.0`.
  `pgx/go.mod` requires this branch's commit of jobs until that tag is there: a
  small pull request then moves it to `v0.3.0`, and `pgx/v0.2.0` is tagged on that.
- **Waiting on you:** nothing.

## 2026-12-22: the review of declared kinds (A8)

- **Reviewed** by Gemini Neon (High), the cross-model review A7 waited for.
- **Fixed:** an unset `Kind` in a filter listed every job. `CancelKind`,
  `GetKind` and `ListKind` (amendment A8, additive) take the kind itself and
  refuse the zero one. The guide's remaining examples use kinds, and it says
  what `Declare` does not cover: other processes on the same table, names only
  `Handle` was given, a `Declare` in a test's body. `kinds` is behind a
  read-write lock. The missing tests the review listed are added.
- **Not taken:** a check at start that every declared kind has a handler
  (`UnhandledKinds`, the review's second finding). It would be new API rather
  than a fix, and a process may well declare kinds another one handles.
- **Second look** by Neon at these fixes, the same day: no new defects. A8 now
  says why there is no handler check, and two tests it missed are added: the
  zero `Kind` is refused before the store is asked, and a recorder finds an
  event's kind.
- **Skill** updated for `v0.2.0` after its pull request (#12) merged: declared
  kinds in place of the app's own name type.
  Neon read it and found gaps, now filled:
  examples that dropped errors, a task that ignored a missing transaction
  while the test example ran it on a store with none, and `ListKind`'s rule on
  `Filter.Name`. Nothing but a cross-model look checks a skill's sentences.
- **Next:** the merge, then `v0.2.0`.
- **Waiting on you:** nothing.

### Postmortem: an unset kind listed every job

- **How it got in:** A7 made the name a Go value but gave it back to `List`,
  `Cancel` and `Get` as text, through `Name()`. The zero `Kind`'s name is the
  one text that `Filter` reads as "all". A7 guarded the zero `Kind` in
  `HandleKind` and in `Validate`, and missed the three calls it added no method
  for.
- **Why nothing caught it:** the tests used `Name()` only on declared kinds,
  and none listed, cancelled or read a job through a kind at all.
- **What catches it now:** `TestZeroKindIsRefusedEverywhere` gives an unset
  and an unknown kind to every method that takes one.

## 2026-12-16: declared kinds (A7)

- **Asked by you** (neozp, "no magic strings"): job names as typed values
  that business code declares and uses everywhere, checked when the app is
  built.
- **Landed** (pull request, not merged): amendment A7, additive.
  `jobs.Declare(name)` returns a `Kind`; `HandleKind`, `Kind.Job`,
  `Kind.Name`, `Kinds` and `LookupKind`. The guide and the package example
  use kinds.
- **Decided for you (defaults):** additive, so `Handle` and `Job.Name` keep
  their strings and nothing written against v0.1 breaks; a second `Declare`
  of a name panics, as a second `Handle` does; `Kinds()` is sorted by name;
  the kind carries no payload type (a payload stays bytes).
- **Next:** the cross-model review, then `v0.2.0`.
- **Waiting on you:** the review on your computer, then the tag.

## 2026-12-16: project skills for Claude and Gemini (docs and CI only)

- **Asked by you:** "Add skills to the repos" (2026-12-16): the neozp skills
  lived only in `~/.claude/skills` on one computer, so cloud sessions and agy
  never loaded them.
- **Landed:** `.claude/skills/jobs/SKILL.md`, brought up to this repository's
  current release, plus neozp's design rules (`.claude/skills/neozp/`,
  vendored from epistemer/neozp); identical copies in `.agents/skills/` for
  agy; `AGENTS.md` with a Skills section, which `CLAUDE.md` and
  `GEMINI.md` import; a `Skills` CI job running neozp's `tools/agents/check`
  (copies identical, the skill changed with the API, release tags listed).
- **Next:** update the skill in the same pull request as any public API
  change.

## 2026-12-14: fixes from the cross-model review

- **Fixed** four findings of the 2026-12-14 Gemini review, each with a test
  that failed on rc.1: a cancelled job ran again on takeover, the lease kept
  renewing after `ErrShutdownTimeout`, a shutdown before `Begin` spent an
  attempt, and a task started after the previous one's context ended. The
  first needed amendment A6 (`Claim.CancelRequested`), additive.
- **Not fixed** (left for a later look): a cancel that lands while a fast task
  commits gives `cancelled` with a `done` event; `Cancel` or `Schedule` inside
  a task acts before the transaction commits; `pgx.Wait` overflows for very far
  schedules; `maybePrune` uses the runner's clock.
- **Not yet reviewed** by a second model.
- **Release:** tag `v0.1.0`, then a commit moving `pgx/` and `jobsschema/` off
  `v0.1.0-rc.1` and its replace, then `pgx/v0.1.0` and `jobsschema/v0.1.0`.

## 2026-12-11: M1–M4 built, M5's guide

- **Asked by you:** "If there is any work to be done that isn't blocked on a
  decision about the business or the API design, then I expect you to work on
  it" (2026-12-11).
- **Landed:** the core, the runner, `jobstest`, `storetest` (18 cases),
  `jobs/pgx` and `jobs/jobsschema`, each module's tests passing with `-race`;
  the pgx store passes the whole suite, the three transactional cases
  included, on PostgreSQL 16, which CI now runs as a container on Linux. The
  shared transaction's load: 2,000 runs with one business write each in
  2.3 s at concurrency 8, about 860 a second, on a local PostgreSQL 16.
  [guide.md](guide.md) and the CHANGELOG are written.
- **Decided for you (Claude):** amendments A1–A5 in interface §12, each a
  clarification or an addition: `ErrCancelRequested` from `Renew`; helpers
  for stores; a task's context reaching the run's transaction; the test
  clock's `Watch` and `pgx.Store.Follow`; attempts and `NotAfter` checked by
  the runner, with zero settings read at run time so `Enqueue` writes what
  `Schedule` writes.
- **Next:** release candidate `v0.1.0-rc.1` (and `pgx/`, `jobsschema/`); then
  the cross-model review and the `jobs` skill, which need a session on your
  computer, and M6, Confab on jobs/pgx.
- **Waiting on you:** the three tags. Claude's cloud session can't push tags
  (GitHub answers 403), so a session on your computer tags the commit that
  points `pgx` and `jobsschema` at `v0.1.0-rc.1`:
  `git tag v0.1.0-rc.1 && git tag pgx/v0.1.0-rc.1 && git tag jobsschema/v0.1.0-rc.1 && git push origin v0.1.0-rc.1 pgx/v0.1.0-rc.1 jobsschema/v0.1.0-rc.1`.

## 2026-12-11: the interface locked

- **Asked by you:** the lock, on 2026-12-11 (neozp D18), taking Claude's
  pick: lock as drafted, §11's eight points at their defaults. An
  app built on neozp needs scheduled work inside its Postgres
  transaction, which D15's pgx-first engine gives.
- **Landed:** `docs/interface.md` marked locked; roadmap M0.4 ticked.
- **Next:** M1, the core.
- **Waiting on you:** nothing.

## 2026-12-02: the answers, the revised brief, the interface draft

- **Asked by you:** Q1–Q14, answered one by one on 2026-12-02 (neozp D13–D15).
- **Landed:** `docs/brief.md` revised to the answers (§0.1 a vocabulary, §10
  the answers, §14 what changed and why) and `docs/interface.md` drafted for
  your lock (M0.4a). The roadmap has the build plan (M1–M6, v0.1.0, v0.2).
- **Decided for you (Claude), in the draft, overturnable at the lock:** the
  eight points of interface §11: `Every`'s first run at the call and
  `Starting(t)`; `jobs.schedule.every` read when a job is scheduled and stored
  with it; phase labels as `i18n.Key` handles until genx can ship labels;
  `Schedule`'s accessors, `Next` and `RestoreSchedule` exported for store
  authors; `Job.NotAfter` and an `Expired` phase in v0.1 (messages' deadline);
  `pgx.Enqueue` seen at the next poll, `LISTEN/NOTIFY` in v0.2; tasks of a run
  sequential; an hourly `Prune`. Also: a run's transaction is opened on a
  second connection after the claim commits (the lease must be visible to
  everyone), and messages' secret kinds stay in memory, so they are not jobs.
- **Next:** M0.4, your lock of `docs/interface.md`; then M1.
- **Waiting on you:** the lock (a Decision on the board, "jobs: lock
  interface.md"), with §11's eight points; answer none and they take their
  defaults.

## 2026-12-01: M0.3, the spikes (S1–S5)

- **Landed:** `spikes/s1-bolt` (S1–S4) and `spikes/s5-pgx` (S5), each its own
  module, with [ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md) and
  [ADR 0002](adr/0002-spike-s5-pgx-claim.md).
- **Found:** the bolt store's shape holds: four runners ran forty jobs once
  each; a crashed claim is taken over after the lease and the late outcome is
  refused; the heartbeat keeps a long handler's job and a lost lease cancels
  its context; shutdown puts a job back uncounted; `Every` keeps its anchor
  across a day's outage. At 100,000 queued jobs `Wait` and `Claim` cost
  microseconds, a due claim 2.4 ms with fsync, the file 291 bytes a job.
  `jobs/pgx`'s claim fits `Store` unchanged and measured 390–420 a second.
- **Decided for you:** none of Q1–Q14's defaults changes. Four proposals for
  the brief, none touching an exported name: P1 `Claim` looks before it
  writes (a write transaction for nothing due cost 1.9 ms against a `Wait`'s
  1.7 µs); P2 a database store's test clock is a `jobs_clock` row; P3 the
  guide states the lease-loss window (up to `lease/3`); P4 the spikes' tests
  are the first conformance cases. They are in the board's Decision item for
  the questions.
- **Next:** `docs/interface.md` (M0.4), after epistemer's answers to Q1–Q14.
- **Waiting on you:** the brief's Q1–Q14 (§10), each with a default.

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
  F59–F65, and what a full scheduler offers.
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
