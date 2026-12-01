# ADR 0002: Spike S5, `jobs/pgx`'s claim, run against PostgreSQL

| | |
|---|---|
| Status | Accepted (a spike's finding; the interface and Q1–Q14 are epistemer's) |
| Date | 2026-12-01 |
| Roadmap item | M0.3 (spike S5) |
| Deciders | Claude (the spike); epistemer at the interface lock (M0.4) |

## Context

Brief §5 says the interface is locked only after `jobs/pgx`'s claim has been
sketched against it (Q1). S5 was asked "on paper"; it was cheap to run it:
`spikes/s5-pgx` holds the schema (`schema.sql`), the store's methods as the
SQL they would be (`store.go`: `Put`, `Claim`, `Renew`, `Done`, `Retry`,
`Shutdown`, `Wait`) and tests that run them against PostgreSQL 16 (set
`JOBS_S5_DSN`; the spike skips otherwise).

## Findings

- **The `Store` interface fits Postgres unchanged.** Every method of §5
  becomes one or two plain statements; `Finish(token, outcome)`'s variants
  (done, retry, permanent, shutdown, cancel, an `Every` run's end) are
  `UPDATE … WHERE name = $ AND key = $ AND token = $::uuid AND phase =
  'running'`, and **zero rows affected is `ErrLeaseLost`**. Nothing in `Store`
  needs a database-specific parameter, and every write is a plain statement, so
  `WithTx(tx)` (v0.2) is possible: the job's rows join the app's transaction.
- **One index serves `Claim` and `Wait`**: `wake_at` is the available time of a
  queued job and the lease end of a running one, `NULL` for a terminal one,
  with a partial index `(name, wake_at) WHERE phase IN ('queued','running')`.
  `Claim` is `SELECT … WHERE name = ANY($1) AND phase IN (…) AND wake_at <=
  jobs_now() ORDER BY wake_at FOR UPDATE SKIP LOCKED LIMIT 1`, then an
  `UPDATE` setting `Running`, `attempts + 1`, a `gen_random_uuid()` token and
  the lease, in one transaction; `Wait` is one `min(wake_at) − jobs_now()`.
  This is Confab's claim (S1's Postgres result) with a token, the database's
  clock and the exhausted-job rule.
- **The store owns the clock in Postgres too**, with `jobs_now()` and a
  one-row `jobs_clock(skew)`: production leaves the skew at zero (`now()`);
  `jobstest.Clock.Advance` updates it, so the same conformance suite moves time
  on a database store. (This is how §5's "a database one that is given it as
  the clock to ask" can be built; it is not in the brief; P2.)
- **Measured:** four runners over forty jobs ran each exactly once, at
  390–420 claim-and-done a second against a Postgres container on the same
  machine (the bolt store's figure is 175–225: it commits one fsynced
  transaction for each claim and each outcome; both are far above what a
  scheduler of reminders asks). Lease takeover with the database's clock moved by `jobs_clock`, a
  stale token's `Done` and `Renew` refused, a poison job failed at its attempt
  maximum, shutdown putting a job back with the attempt uncounted, and an
  `Every` outage keeping the anchor grid (next tick 26 h after the anchor
  after a 24 h 20 min skip) all pass, the same cases as S1, S2 and S4.
- **Not tested here:** the 100,000-row scale (an index on `(name, wake_at)`
  makes it a range scan; S3's bolt figure is the one to compare against if an
  app asks), replicas on different hosts (the clock is the database's, so
  host skew can't matter by construction), and a `Recorder` event stream.

## Decision

`jobs/pgx` fits the interface as sketched; Q1's default (bolt in v0.1, pgx in
v0.2, one conformance suite) stands, and nothing blocks locking the interface.
One proposal for the brief:

- **P2.** §5 says how a database store's clock moves in tests: a `jobs_now()`
  function over a one-row `jobs_clock` table, which `jobstest` advances; the
  production default is `now()`.

## Consequences

`spikes/s5-pgx` stays as the record until `jobs/pgx` exists.
