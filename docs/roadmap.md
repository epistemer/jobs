# Roadmap

Third of the three new packages (neozp decision D5). Its brief waited until Confab had a real job (neozp roadmap I4); it starts from that code (example#17).

## What the brief will start from

- Confab, which today runs `auth.Sweep` in a bare goroutine. Its iteration 4 (neozp roadmap I4) adds a real job: a call for papers that closes at a date.
- zp's scheduler, read as a record of needs: cron and ISO 8601 schedules, executions stored in the database, overlap strategies, recovery of missed runs, a reaper for stale tasks, worker pools, and idempotency keys for side effects that must not run twice.

## M0: the brief

| ✓ | Item | Done when |
|---|---|---|
| ☑ | M0.1 `docs/brief.md`: what the record of needs teaches, the idea, decisions (each marked epistemer or Claude), the API sketch, open questions with defaults | written (2026-12-01), from Confab's iteration 4 ([example#17](https://github.com/epistemer/example/pull/17)) |
| ☑ | M0.2 A review by the other model family | [review 0001](reviews/0001-brief.md) (2026-12-01): eight findings, three critical, each accepted or answered; the brief revised, with spike S5 and questions Q13–Q14 added |
| ☑ | M0.3 Spikes for the risky decisions | S1–S4 ([ADR 0001](adr/0001-spikes-s1-s4-bolt-store.md)) and S5 ([ADR 0002](adr/0002-spike-s5-pgx-claim.md)) done (2026-12-01); the brief's shape holds, no Q default changes, proposals P1–P4 |
| ☐ | M0.4 `docs/interface.md`, locked by epistemer | locked; build milestones planned here |

Ownership: [ownership.md](ownership.md), delegated by epistemer on
2026-11-24.
