package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

type whenFailed = func(ctx context.Context, r Run, s State) error

// WhenFailed sets the func called when a run of k's jobs ends badly for good:
// its last attempt failed, or an attempt was Permanent (Failed); its attempts
// were found spent, because the last one never came back (Failed); or its
// NotAfter passed before it started (Expired). f says what becomes of the app's
// own record then (amendment A9).
//
// f's ctx is as a task's: on a store with transactions it carries the one that
// writes the run's end (pgx.Tx(ctx)). r is the run that is over, with its
// payload. s is its end: Phase is Failed or Expired, and LastError says why it
// failed.
//
//	j.HandleKind(SendInvoice, sendInvoice)
//	j.WhenFailed(SendInvoice, func(ctx context.Context, r jobs.Run, s jobs.State) error {
//		tx, ok := pgx.Tx(ctx)
//		if !ok {
//			return errors.New("no transaction")
//		}
//		_, err := tx.Exec(ctx, "UPDATE invoices SET sent = 'failed', why = $2 WHERE id = $1", r.Key, s.LastError)
//		return err
//	})
//
// On a store with transactions f's writes and the run's end are one commit:
// both are kept, or neither. What the attempt itself wrote is gone by then, as
// after any failed attempt. When f returns an error the run isn't over: the job
// waits jobs.retry.max_backoff, Queued with its LastError, and then f is called
// again, without the tasks. The same holds when the process stops while f runs. So
// f may be called more than once for one run, and anything it does outside the
// database must be safe to repeat.
//
// f isn't called for an attempt that will be tried again, nor for a job that was
// cancelled: whoever cancels it writes the record. An Every job's f is called for
// each run that fails for good, and the schedule goes on. f has
// jobs.shutdown_timeout to finish, and can't schedule its own job, which is still
// running (ErrRunning).
//
// WhenFailed panics on the zero Kind, on a nil f, on a kind that HandleKind
// wasn't given yet, on a second call for a kind, and once Run or RunDue began.
func (j *Jobs) WhenFailed(k Kind, f func(ctx context.Context, r Run, s State) error) {
	switch {
	case k.IsZero():
		panic("jobs: WhenFailed with the zero Kind; declare one with jobs.Declare")
	case f == nil:
		panic(fmt.Sprintf("jobs: WhenFailed(%q) with a nil func", k.name))
	case j.frozen.Load():
		panic(fmt.Sprintf("jobs: WhenFailed(%q) after Run or RunDue began", k.name))
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.tasks[k.name]; !ok {
		panic(fmt.Sprintf("jobs: WhenFailed(%q) before HandleKind: only the process that runs a kind hears of its failures", k.name))
	}
	if _, ok := j.failed[k.name]; ok {
		panic(fmt.Sprintf("jobs: WhenFailed(%q) twice", k.name))
	}
	j.failed[k.name] = f
}

func (j *Jobs) failedOf(name string) whenFailed {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.failed[name]
}

// tells reports whether o ends r for good and its kind has a WhenFailed func.
func (j *Jobs) tells(name string, o Outcome) bool {
	return (o.Kind == OutcomeFailed || o.Kind == OutcomeExpired) && j.failedOf(name) != nil
}

// tell ends a run through its kind's WhenFailed func: f and the outcome in one scope,
// or, when that can't be, the outcome held for later. abandon is execute's.
func (j *Jobs) tell(parent context.Context, log *slog.Logger, c Claim, r Run, o Outcome, ev Event, at time.Time, abandon <-chan struct{}) {
	if c.Ended == 0 && (o.Kind == OutcomeExpired || r.Attempt < r.MaxAttempts) {
		// If this process stopped while f runs, the next claim would run the tasks:
		// late, or again after a Permanent error. So that the run is over is written
		// first, and its next claim, at once, is for f alone.
		o.Held, o.After, o.Next = true, 0, time.Time{}
		ctx, cancel := j.outCtx(parent)
		defer cancel()
		if err := j.store.Finish(ctx, c.Token, o); err != nil {
			j.outcomeErr(parent, log, err)
		}
		return
	}
	select {
	case <-abandon:
		// Run has returned: f and a longer lease are for the next process.
		o.Held, o.After, o.Next = true, 0, time.Time{}
		j.write(parent, log, c.Token, o, ev)
		return
	default:
	}
	err := j.tryTell(parent, log, c, r, o, at)
	switch {
	case err == nil:
		j.emitOutcome(ev, o)
		return
	case errors.Is(err, ErrLeaseLost):
		j.outcomeErr(parent, log, err)
		return
	case errors.Is(err, ErrCancelRequested):
		j.write(parent, log, c.Token, Outcome{Kind: OutcomeCancelled, Err: o.Err, Reason: ReasonCancelled}, ev)
		return
	}
	log.ErrorContext(parent, "jobs: WhenFailed; the run's end waits for it", "reason", o.Reason, "err", err)
	o.Held, o.After, o.Next = true, j.cfg.maxBackoff(), time.Time{}
	j.write(parent, log, c.Token, o, ev)
}

// tryTell's error is the store's; one of f's own never matches a store's error, so that
// what f met in another job says nothing about this one.
func (j *Jobs) tryTell(parent context.Context, log *slog.Logger, c Claim, r Run, o Outcome, at time.Time) error {
	ctx, cancel := j.outCtx(parent)
	defer cancel()
	// The heartbeat has stopped, so the lease is made to last as long as f may.
	switch err := j.store.Renew(ctx, c.Token, j.cfg.lease()+j.cfg.shutdownTimeout()); {
	case errors.Is(err, ErrLeaseLost), errors.Is(err, ErrCancelRequested):
		return err
	case err != nil:
		log.WarnContext(parent, "jobs: renew", "err", err)
	}
	scope, err := j.store.Begin(ctx, c)
	if err != nil {
		return fmt.Errorf("jobs: the store could not begin: %w", err)
	}
	st := State{
		Name: r.Name, Key: r.Key, Phase: Failed, Schedule: r.Schedule, ScheduledAt: r.ScheduledAt,
		Attempts: r.Attempt, LastError: o.Err, RunID: r.ID, Finished: at,
	}
	if o.Kind == OutcomeExpired {
		st.Phase, st.Attempts = Expired, 0
	}
	f := j.failedOf(r.Name)
	r.Task = 0
	if err := call(scope.Context(ctx), func(ctx context.Context, r Run) error { return f(ctx, r, st) }, r, log); err != nil {
		rctx, cancel := j.outCtx(parent)
		defer cancel()
		_ = scope.Rollback(rctx, Outcome{}) // only discards; tell writes the outcome
		return errors.New(err.Error())
	}
	return scope.Commit(ctx, o)
}
