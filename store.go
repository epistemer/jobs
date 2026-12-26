package jobs

import (
	"context"
	"time"
)

// Clock tells the time. A store is built with one and owns it: no Store
// method takes a now.
type Clock interface{ Now() time.Time }

// Store keeps jobs. jobs/pgx is the store of v0.1; jobstest.NewStore is an
// in-memory one for tests. Every store passes jobs/storetest.
//
// A store's methods other than Claim, Renew, Begin and Finish may be called
// with a task's context; a store with transactions then runs them in the
// run's transaction, so a task can schedule, cancel or read jobs together
// with its own writes (amendment A3).
type Store interface {
	// Put creates or moves a job (upsert by name and key). A running job is
	// ErrRunning. A new or moved job gets a new run id, phase Queued, no
	// attempts and no LastError. Its first run is Schedule.At(); an Every
	// schedule whose At is zero starts at the store's now, which the store
	// stores as its anchor (amendment A3). Put returns the stored State.
	Put(ctx context.Context, j Job) (State, error)
	Delete(ctx context.Context, name, key string) error // a queued or finished job; ErrNotFound; ErrRunning
	Get(ctx context.Context, name, key string) (State, error)
	List(ctx context.Context, f Filter) ([]State, string, error)

	// Claim returns the earliest available job among names, or false: a
	// Queued one whose time has come, or a Running one whose lease ended. In
	// one transaction it sets Running, a lease, a new claim token and
	// Attempts + 1. It looks before it writes where the store can (P1). The
	// runner, not the store, fails a job claimed past its attempts and expires
	// one past its NotAfter, with Finish.
	Claim(ctx context.Context, names []string, lease time.Duration) (Claim, bool, error)
	// Renew extends the lease: ErrLeaseLost on a stale token, and
	// ErrCancelRequested (the lease renewed) when a cancel was requested.
	Renew(ctx context.Context, token string, lease time.Duration) error
	// Begin opens the run's scope after the claim committed (§5.1).
	Begin(ctx context.Context, c Claim) (Scope, error)
	// Finish writes an outcome with no scope: the claim's failure paths, the
	// attempt-exhausted and Expired cases found at claim, shutdown, and a held
	// outcome (amendment A9).
	// ErrLeaseLost on a stale token. A requested cancel turns any outcome into
	// Cancelled.
	Finish(ctx context.Context, token string, o Outcome) error

	RequestCancel(ctx context.Context, name, key string) (CancelResult, error)
	// Wait returns how long until the earliest Queued job among names is
	// available or the earliest lease ends, on the store's clock; false when
	// none is live.
	Wait(ctx context.Context, names []string) (time.Duration, bool, error)
	// Prune deletes finished jobs that finished before finishedBefore.
	Prune(ctx context.Context, finishedBefore time.Time) (int, error)
}

// Claim is a claimed run.
type Claim struct {
	Run      Run       // Attempt counts this claim; Task is 0
	Token    string    // an unguessable opaque value, new at every claim
	LeaseEnd time.Time // on the store's clock: the claim's time plus the lease
	Timeout  time.Duration
	// CancelRequested is set when a cancel was requested while an earlier
	// claim held the job: the runner finishes it Cancelled without running it
	// (amendment A6).
	CancelRequested bool
	// Ended is OutcomeFailed or OutcomeExpired when an earlier claim's outcome
	// was Held: the run is over, and only its end is still to be written. Such a
	// claim adds nothing to Attempts, and LastError is the held Outcome's Err
	// (amendment A9). Both are zero for any other claim.
	Ended     OutcomeKind
	LastError string
}

// Scope is one run's unit of work. A store with transactions makes the tasks'
// effects and the outcome one commit.
type Scope interface {
	// Context returns ctx carrying what the store's own package reads back (the
	// transaction, for pgx).
	Context(ctx context.Context) context.Context
	// Commit makes the scope's effects durable together with the outcome: Done or
	// an Every run's next tick, with the tasks' effects; Failed or Expired, with
	// those of a WhenFailed func (amendment A9). ErrLeaseLost (and the effects
	// rolled back) on a stale token. A Failed or Expired one is ErrCancelRequested,
	// the effects rolled back and the run left as it was, when a cancel was
	// requested.
	Commit(ctx context.Context, o Outcome) error
	// Rollback discards the tasks' effects and writes the outcome (Retry, Failed,
	// Requeue or Cancelled) in a transaction of its own. A zero Outcome writes
	// none: the effects are discarded and the run stays claimed, for its end to be
	// written in another scope (amendment A9).
	Rollback(ctx context.Context, o Outcome) error
	Transactional() bool
}

// OutcomeKind is what became of an attempt.
type OutcomeKind int

// The outcome kinds.
const (
	OutcomeDone OutcomeKind = iota + 1
	OutcomeRetry
	OutcomeFailed
	OutcomeCancelled
	OutcomeRequeue // shutdown: queued again, available now, the attempt not counted
	OutcomeExpired
)

// Outcome is what a store writes when an attempt ends.
//
// A store applies it so: Done with no Next finishes the job Done, and with a
// Next queues the next run at Next with a new run id, no attempts and no
// LastError. Retry queues the same run again after After, keeping Err. Failed
// with no Next finishes the job Failed; with a Next it queues the next run
// and keeps Err as LastError. Cancelled and Expired finish the job. Requeue
// queues the run again, available now, and takes the attempt back, if the claim
// added one.
//
// A Held Failed or Expired doesn't end the run yet (amendment A9): the job is
// queued, available after After, with its run id, its Attempts (0 for Expired)
// and Err as LastError unless that is empty. The next claim has Ended set to Kind,
// until an outcome that isn't Held is written or the job is moved.
type Outcome struct {
	Kind   OutcomeKind
	Err    string        // LastError text (not for Done)
	Reason string        // the Event's Reason
	After  time.Duration // OutcomeRetry: the wait before the next attempt, backoff and RetryAfter combined; with Held, before the next claim
	Next   time.Time     // OutcomeDone of an Every job, or OutcomeFailed of one: the next tick; zero for At
	Held   bool          // OutcomeFailed or OutcomeExpired: the kind's WhenFailed could not take it yet (A9)
}

// CancelResult is what RequestCancel did.
type CancelResult int

// The cancel results.
const (
	CancelledQueued CancelResult = iota + 1 // the job was queued and is now Cancelled (or was already finished)
	CancelRequested                         // the job is running; its runner ends it
)

// State is a job as an activity page shows it.
type State struct {
	Name, Key   string
	Phase       Phase
	Schedule    Schedule
	ScheduledAt time.Time // the current or last run's due time
	AvailableAt time.Time // when a retry or takeover may run it; zero when not queued
	Attempts    int       // of the current run
	LastError   string    // the last failed attempt's error text; empty after a Done
	RunID       string
	Finished    time.Time // zero while live
}

// Filter selects the jobs List returns.
type Filter struct {
	Name   string  // exact; empty: all (for a declared kind, ListKind)
	Phases []Phase // empty: all
	Limit  int     // 0: 50; at most 500
	Cursor string  // from a previous List; empty for the first page
}

// PageLimit returns f.Limit as a store applies it: 50 for 0 or less, at most
// 500 (amendment A2).
func (f Filter) PageLimit() int {
	switch {
	case f.Limit <= 0:
		return 50
	case f.Limit > 500:
		return 500
	}
	return f.Limit
}
