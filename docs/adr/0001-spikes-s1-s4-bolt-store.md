# ADR 0001: Spikes S1–S4, the bolt store, its claim, lease, scale and `Every`

| | |
|---|---|
| Status | Accepted (a spike's finding; the interface and Q1–Q14 are epistemer's) |
| Date | 2026-12-01 |
| Roadmap item | M0.3 (spikes S1, S2, S3, S4) |
| Deciders | Claude (the spike); epistemer at the interface lock (M0.4) |

## Context

Brief §5 gives `jobs/bolt`: protobuf records in one primary bucket, one
wake-time index, a store that owns its clock, claim tokens and leases.
§11's S1–S4 ask whether that shape holds. The spike is
`spikes/s1-bolt` (its own module; nothing is in the library root): the store
and a small runner as the brief describes them (`Put`, `Claim`, `Renew`,
`Finish`, `Wait`; records encoded with `protowire` at the field numbers a real
`jobs.proto` would have, so no codegen), and tests that run them. Numbers are
from one machine, an ext4 SSD, bbolt v1.5.0 with fsync on; they are orders
of magnitude, not benchmarks.

## Findings

### S1: claim under concurrency, and a crash

- Four runners over forty due jobs ran each job **exactly once** (`TestS1ClaimExclusivity`),
  at 175–225 claim-and-finish per second with four runners in one process.
  Confab's Postgres result (four runners, forty jobs, once each) is matched.
- A claimed job whose process dies is **taken over after the lease**, with
  `Attempts` 2 and a new token; the dead process's late `Finish` and `Renew`
  both return `ErrLeaseLost` and change nothing (`TestS1CrashBetweenClaimAndFinish`).
- **Attempts are counted at claim.** A job found `Running` with its lease ended and
  `Attempts` at its maximum is failed (`attempts exhausted`) instead of run
  again, so a handler that kills the process can't loop for ever
  (`TestS1PoisonJobFails`).

### S2: lease, heartbeat, shutdown

- With a 300 ms lease and a handler that runs for five leases and more, the
  runner's heartbeat (every `lease/3`) kept the job: a second runner never
  claimed it (`TestS2Heartbeat`).
- A handler whose heartbeat stopped lost the job to a second process after the
  lease. When its heartbeat resumed, the renewal was refused with
  `ErrLeaseLost`, **the handler's context ended** within one renewal interval,
  and its outcome was dropped: the new claim's record was unchanged
  (`TestS2LeaseLostCancelsAndDropsOutcome`).
- A handler cut off by shutdown (it returned the context's error) is put back:
  `Queued`, available now, `Attempts` back to 0, so a restart resumes it
  (`TestS2ShutdownPutsItBack`).
- **The window to document:** a runner learns the lease is lost only at its
  next renewal, so a handler may run up to `lease/3` after another process
  took over. That is the at-least-once overlap, and the idempotency key
  (brief D15) is the answer; the guide must say so next to the heartbeat.

### S3: protobuf records and the wake-time index at 100,000 jobs

100,000 queued jobs over 200 names, of which this runner handles three (1.5%):

| | p50 | p99 |
|---|---|---|
| `Wait`, nothing due | 1.7 µs | 4 µs |
| `Claim`, nothing due (with the read-only look, below) | 1.6 µs | 9 µs |
| `Claim`, a due job, with fsync | 2.4 ms | 9.4 ms |
| `Finish`, with fsync | 2.3 ms | 9.2 ms |
| `Claim`, beside an app writing a record per transaction in the same file | 6.3 ms | 17 ms |

- **Load:** 30,000–40,000 jobs a second when batched (1,000 to a transaction);
  the file is **27.8 MiB, 291 bytes a job**, index included.
- **`Wait` and `Claim` do not depend on the queue's size**: they seek once per
  handled name in the index.
- **`Claim` must look before it writes.** The first version opened an `Update`
  transaction for every poll; with nothing due it still committed (a meta page
  write and an fsync) and cost **1.9 ms, a thousand times a `Wait`**. A
  `Claim` that first asks the index through a read-only transaction costs the
  same as `Wait`. This is not in brief §5; it is proposed (P1 below).
- **Beside an app's writes** in the same file, the app managed 358 records a
  second and the runner 178 claims a second: they take turns at the file's one
  write lock and one fsync each. That confirms the brief's default of a file of
  its own, and its warning for a shared `*bbolt.DB`. `db.Batch` would merge
  concurrent transactions into one fsync; it is untested here, and the brief
  already defers it until a measurement asks (S3 asked: a few hundred
  transactions a second is enough for any job rate a single-process app has).

### S4: `Every` across a restart

An `Every(1h)` job anchored at `t0`: its first run ended, the process stopped,
the clock moved **24 h 20 min** ahead, the store reopened. It ran **once**
(not once per missed tick) and the next tick was `t0 + 25 h`, on the anchor's
grid, not `now + 1 h` (`TestS4EveryAcrossRestart`). A run that fails for good
(five attempts) records `LastError` and queues the next tick: it fails the run,
not the schedule, as §4.1 says. Brief Q3's anchored default holds.

## Decision

The brief's shape for `jobs/bolt` holds on all four counts; none of the Q1–Q14
defaults changes. Three proposals come out of it, for the brief and for
epistemer's reading with the questions (none changes an exported name):

- **P1.** §5: *`Claim` looks at the wake-time index in a read-only transaction
  and opens a write transaction only when something is due.* (S3)
- **P3.** The guide states the lease-loss detection window (up to `lease/3`)
  beside the heartbeat. (S2)
- **P4.** `jobstest` gets the spike's tests as the first cases of the
  conformance suite: exactly-once under four runners, takeover with a stale
  token refused, poison job failed, shutdown putting a job back, `Every`
  across an outage. (S1, S2, S4)

## Consequences

`spikes/s1-bolt` stays in the repository as the record (a separate module, so
the library's `go.mod` carries nothing from it) until `jobs/bolt` exists, then
is deleted.
