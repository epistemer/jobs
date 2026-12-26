# Roadmap

Third of the three new packages (neozp decision D5). Its brief waited until Confab had a real job (neozp roadmap I4); it starts from that code (example#17).

## What the brief will start from

- Confab, which today runs `auth.Sweep` in a bare goroutine. Its iteration 4 (neozp roadmap I4) adds a real job: a call for papers that closes at a date.
- What a full scheduler offers, read as a record of needs: cron and ISO 8601 schedules, executions stored in the database, overlap strategies, recovery of missed runs, a reaper for stale tasks, worker pools, and idempotency keys for side effects that must not run twice.

## M0: the brief

| ✓ | Item | Done when |
|---|---|---|
| ☑ | M0.1 `docs/brief.md`: what the record of needs teaches, the idea, decisions (each marked epistemer or Claude), the API sketch, open questions with defaults | written (2026-12-01), from Confab's iteration 4 ([example#17](https://github.com/epistemer/example/pull/17)) |
| ☑ | M0.2 A review by the other model family | [review 0001](reviews/0001-brief.md) (2026-12-01): eight findings, three critical, each accepted or answered; the brief revised, with spike S5 and questions Q13–Q14 added |
| ☑ | M0.3 Spikes for the risky decisions | S1–S4 ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md)) and S5 ([ADR 0002](adr/0002-spike-s5-pgx-claim.md)) done (2026-12-01); the brief's shape holds, no Q default changes, proposals P1–P4 |
| ☑ | M0.3b epistemer answers the brief's open questions (§10) | answered 2026-12-02: jobs is the engine, `pgx` first with a transaction shared by a run's tasks, a per-schedule `Every` timing, the rest the defaults (neozp D13–D15) |
| ☑ | M0.4a `docs/interface.md` drafted from the answers | [interface.md](interface.md) (2026-12-02), eight open points in §11 with defaults |
| ☑ | M0.4 `docs/interface.md`, locked by epistemer | locked on 2026-12-11 (neozp D18), §11 at its defaults; the build milestones below start |

## Build (planned at the draft; fixed at the lock)

| ✓ | Item | Done when |
|---|---|---|
| ☑ | M1 core: `Job`, `Schedule` (`At`, `Every`, timing), `Run`, `Task`, `Handle`, errors with i18n keys, `Phase` labels, `Config` and the `jobsschema` module | unit tests; `labels` and errors pass `i18ntest`; `jobsschema` generates getters in a toy app; done 2026-12-11 |
| ☑ | M2 `jobstest` (clock, in-memory store, helpers) and `jobs/storetest`, the conformance suite with the spikes' tests (P4) | the in-memory store passes the suite, `-race`; done 2026-12-11 |
| ☑ | M3 the runner: claim, lease heartbeat, outcome, backoff, shutdown, `Recorder`, `RunDue` | the suite and the §7 runner tests pass; four runners, forty jobs, once each; done 2026-12-11 |
| ☑ | M4 `jobs/pgx`: the schema and migrations, the store, the scope with the shared transaction, `Tx`, `Enqueue`, the test clock | the suite and the transactional cases pass on PostgreSQL 16 (a CI service); the shared transaction's load measured (brief §11); done 2026-12-11: 2,000 runs, one write each, about 860 a second at concurrency 8 |
| ◐ | M5 guide and examples: the idempotency rule, the lease-loss window, a reconcile job, the F59 warning, a long-transaction note; CHANGELOG; the `jobs` skill | the repo's docs complete; a cross-model review of the code; guide and CHANGELOG done 2026-12-11; the skill and the review wait for a session on epistemer's computer |
| ☐ | M6 Confab moves onto jobs/pgx and deletes `internal/confab/jobs.go`'s scheduler | Confab's CI green on the release; its findings recorded |
| ☐ | v0.1.0 | tags `v0.1.0`, `pgx/v0.1.0`, `jobsschema/v0.1.0`; release candidate `v0.1.0-rc.1` first, once M1–M4 are on main |
| ☐ | v0.2: `jobs/bolt`, cron with the library epistemer picks, `LISTEN/NOTIFY` | planned once v0.1.0 is out; messages' amendment (messages v0.5, on jobs) starts at v0.1.0 |

Ownership: [ownership.md](ownership.md), delegated by epistemer on
2026-11-24.
