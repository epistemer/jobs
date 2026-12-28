package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync/atomic"
	"time"
)

var (
	errCancelled = errors.New("jobs: the job was cancelled")
	errLost      = errors.New("jobs: the lease was lost")
	errTimeout   = errors.New("jobs: the job's Timeout passed")
)

// execute runs one claim to its outcome. It reports whether the tasks ran.
//
// abandon closes when Run stops waiting for the run at shutdown; the
// heartbeat then stops renewing, so the lease frees the job. RunDue passes
// nil.
func (j *Jobs) execute(parent context.Context, c Claim, lease time.Duration, abandon <-chan struct{}) bool {
	r := c.Run
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = j.cfg.maxAttempts()
	}
	if r.Schedule.kind == KindEvery && r.Schedule.timing == 0 {
		r.Schedule = r.Schedule.withTiming(j.cfg.every())
	}
	if r.IdempotencyKey == "" {
		r.IdempotencyKey = IdempotencyKey(r.Name, r.Key, r.ID)
	}
	started := c.LeaseEnd.Add(-lease) // the claim's time, on the store's clock
	t0 := time.Now()
	log := j.log.With("job", r.Name, "key", r.Key, "run_id", r.ID, "attempt", r.Attempt)
	ev := Event{Name: r.Name, Key: r.Key, RunID: r.ID, Attempt: r.Attempt}

	// The cases found at claim (interface §4.1).
	if c.CancelRequested {
		// Cancelled while an earlier claim held it: not run again (A6).
		j.write(parent, log, c.Token, Outcome{Kind: OutcomeCancelled, Reason: ReasonCancelled}, ev)
		return false
	}
	if c.Ended != 0 {
		// Over since an earlier claim; only its end is still to be written (A9).
		// An expired run has no error: LastError is an earlier run's. A failed one's
		// Reason isn't stored, so it is told from the attempts: of a last attempt that
		// failed, only that.
		o := Outcome{Kind: c.Ended, Reason: ReasonExpired}
		if c.Ended == OutcomeFailed {
			o.Err, o.Reason = c.LastError, ReasonTransient
			switch {
			case r.Attempt < r.MaxAttempts:
				o.Reason = ReasonPermanent
			case r.Attempt > r.MaxAttempts:
				o.Reason = ReasonLeaseLost
			}
			o.Next, _ = r.Schedule.Next(r.Schedule.At(), started, started)
		}
		j.finish(parent, log, c, r, o, ev, started, abandon)
		return false
	}
	if r.Attempt > r.MaxAttempts {
		o := Outcome{Kind: OutcomeFailed, Err: "attempts exhausted: the last attempt did not finish", Reason: ReasonLeaseLost}
		o.Next, _ = r.Schedule.Next(r.Schedule.At(), started, started)
		j.finish(parent, log, c, r, o, ev, started, abandon)
		return false
	}
	if !r.NotAfter.IsZero() && r.Attempt == 1 && started.After(r.NotAfter) {
		j.finish(parent, log, c, r, Outcome{Kind: OutcomeExpired, Reason: ReasonExpired}, ev, started, abandon)
		return false
	}

	ev.Phase = Running
	j.emit(ev)
	log.DebugContext(parent, "jobs: run", "phase", Running)

	runCtx, cancelRun := context.WithCancelCause(parent)
	defer cancelRun(nil)
	akey := r.Name + "\x00" + r.Key
	j.mu.Lock()
	j.active[akey] = cancelRun
	j.mu.Unlock()
	defer func() {
		j.mu.Lock()
		delete(j.active, akey)
		j.mu.Unlock()
	}()

	taskCtx := runCtx
	if c.Timeout > 0 || r.Timeout > 0 {
		d := c.Timeout
		if d <= 0 {
			d = r.Timeout
		}
		var cancelT context.CancelFunc
		taskCtx, cancelT = context.WithTimeoutCause(runCtx, d, errTimeout)
		defer cancelT()
	}

	scope, err := j.store.Begin(runCtx, c)
	if err != nil {
		switch {
		case context.Cause(runCtx) == errCancelled:
			j.write(parent, log, c.Token, Outcome{Kind: OutcomeCancelled, Reason: ReasonCancelled}, ev)
		case parent.Err() != nil:
			// A shutdown before the tasks started: no attempt is spent.
			j.write(parent, log, c.Token, Outcome{Kind: OutcomeRequeue, Reason: ReasonShutdown}, ev)
		default:
			log.ErrorContext(parent, "jobs: begin", "err", err)
			j.finish(parent, log, c, r, j.failure(r, started, t0, fmt.Errorf("jobs: the store could not begin the run: %w", err), ReasonTransient), ev, started.Add(time.Since(t0)), abandon)
		}
		return false
	}

	// The heartbeat renews the lease every lease/3 (guarantee 4).
	var lost, cancelReq atomic.Bool
	hbDone := make(chan struct{})
	hbExited := make(chan struct{})
	go func() {
		defer close(hbExited)
		every := max(lease/3, time.Millisecond)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-hbDone:
				return
			case <-abandon:
				log.WarnContext(parent, "jobs: the shutdown wait ended; the lease is no longer renewed and frees the job")
				return
			case <-t.C:
			}
			rctx, cancel := context.WithTimeout(context.WithoutCancel(parent), every)
			err := j.store.Renew(rctx, c.Token, lease)
			cancel()
			switch {
			case err == nil:
			case errors.Is(err, ErrLeaseLost):
				lost.Store(true)
				cancelRun(errLost)
				return
			case errors.Is(err, ErrCancelRequested):
				cancelReq.Store(true)
				cancelRun(errCancelled)
			default:
				log.WarnContext(parent, "jobs: renew", "err", err)
			}
		}
	}()

	tasks := j.tasksOf(r.Name)
	tctx := scope.Context(taskCtx)
	failedTask := 0
	for i, t := range tasks {
		r.Task = i + 1
		if i > 0 && tctx.Err() != nil {
			// The run was cancelled, timed out, lost or shut down while the
			// previous task finished: the next one doesn't start.
			err, failedTask = context.Cause(tctx), i+1
			break
		}
		if err = call(tctx, t, r, log); err != nil {
			failedTask = i + 1
			break
		}
	}
	close(hbDone)
	<-hbExited
	r.Task = 0
	ev.Task = failedTask

	cause := context.Cause(runCtx)
	switch {
	case lost.Load() || cause == errLost:
		ctx, cancel := j.outCtx(parent)
		_ = scope.Rollback(ctx, Outcome{Kind: OutcomeRetry, Reason: ReasonLeaseLost})
		cancel()
		log.WarnContext(parent, "jobs: lease lost; the outcome is dropped", "reason", ReasonLeaseLost)
		return true
	case cancelReq.Load() || cause == errCancelled:
		j.rollback(parent, log, scope, Outcome{Kind: OutcomeCancelled, Err: errText(err), Reason: ReasonCancelled}, ev)
		return true
	case err == nil:
		o := Outcome{Kind: OutcomeDone}
		o.Next, _ = r.Schedule.Next(r.Schedule.At(), started, started.Add(time.Since(t0)))
		ev.Phase = Done
		ctx, cancel := j.outCtx(parent)
		defer cancel()
		if err := scope.Commit(ctx, o); err != nil {
			if errors.Is(err, ErrLeaseLost) {
				j.outcomeErr(parent, log, err)
				return true
			}
			// The commit failed, so the tasks' effects are gone: a failed attempt.
			log.InfoContext(parent, "jobs: attempt failed", "reason", ReasonTransient, "err", err)
			j.finish(parent, log, c, r, j.failure(r, started, t0, err, ReasonTransient), ev, started.Add(time.Since(t0)), abandon)
			return true
		}
		j.emit(ev)
		return true
	case parent.Err() != nil && errors.Is(err, parent.Err()):
		j.rollback(parent, log, scope, Outcome{Kind: OutcomeRequeue, Reason: ReasonShutdown}, ev)
		return true
	default:
		reason := ReasonTransient
		if context.Cause(taskCtx) == errTimeout {
			reason = ReasonTimeout
		}
		log.InfoContext(parent, "jobs: attempt failed", "task", failedTask, "reason", reason, "err", err)
		o := j.failure(r, started, t0, err, reason)
		if !j.tells(r.Name, o) {
			j.rollback(parent, log, scope, o, ev)
			return true
		}
		// The attempt's transaction goes first: it may hold locks on the very
		// record that WhenFailed's func writes.
		ctx, cancel := j.outCtx(parent)
		_ = scope.Rollback(ctx, Outcome{})
		cancel()
		j.tell(parent, log, c, r, o, ev, started.Add(time.Since(t0)), abandon)
		return true
	}
}

// failure is the outcome of a failed attempt: a retry, or Failed when the
// error is Permanent or the attempts are spent.
func (j *Jobs) failure(r Run, started, t0 time.Time, err error, reason string) Outcome {
	o := Outcome{Err: errText(err), Reason: reason}
	if IsPermanent(err) || r.Attempt >= r.MaxAttempts {
		if IsPermanent(err) {
			o.Reason = ReasonPermanent
		}
		o.Kind = OutcomeFailed
		o.Next, _ = r.Schedule.Next(r.Schedule.At(), started, started.Add(time.Since(t0)))
		return o
	}
	o.Kind = OutcomeRetry
	o.After = max(backoff(r.Attempt, j.cfg.maxBackoff()), retryAfterOf(err))
	return o
}

// backoff is 30 s doubling per attempt up to max, with equal jitter.
func backoff(attempt int, maxBackoff time.Duration) time.Duration {
	b := 30 * time.Second
	for i := 1; i < attempt && b < maxBackoff; i++ {
		b *= 2
	}
	b = min(b, maxBackoff)
	half := b / 2
	if half <= 0 {
		return b
	}
	return half + rand.N(half+1)
}

// outCtx is a fresh bounded context for writing an outcome (guarantee 9).
func (j *Jobs) outCtx(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), j.cfg.shutdownTimeout())
}

func (j *Jobs) rollback(parent context.Context, log *slog.Logger, scope Scope, o Outcome, ev Event) {
	ctx, cancel := j.outCtx(parent)
	defer cancel()
	if err := scope.Rollback(ctx, o); err != nil {
		j.outcomeErr(parent, log, err)
		return
	}
	j.emitOutcome(ev, o)
}

// finish ends an attempt that has no scope, through the kind's WhenFailed func
// when o ends the run for good; at is when it ended, on the store's clock.
func (j *Jobs) finish(parent context.Context, log *slog.Logger, c Claim, r Run, o Outcome, ev Event, at time.Time, abandon <-chan struct{}) {
	if j.tells(r.Name, o) {
		j.tell(parent, log, c, r, o, ev, at, abandon)
		return
	}
	j.write(parent, log, c.Token, o, ev)
}

func (j *Jobs) write(parent context.Context, log *slog.Logger, token string, o Outcome, ev Event) {
	ctx, cancel := j.outCtx(parent)
	defer cancel()
	if err := j.store.Finish(ctx, token, o); err != nil {
		j.outcomeErr(parent, log, err)
		return
	}
	j.emitOutcome(ev, o)
}

func (j *Jobs) outcomeErr(parent context.Context, log *slog.Logger, err error) {
	if errors.Is(err, ErrLeaseLost) {
		log.WarnContext(parent, "jobs: lease lost; the outcome is dropped", "reason", ReasonLeaseLost)
		return
	}
	log.ErrorContext(parent, "jobs: writing the outcome", "err", err)
}

func (j *Jobs) emitOutcome(ev Event, o Outcome) {
	ev.Reason = o.Reason
	switch o.Kind {
	case OutcomeDone:
		ev.Phase = Done
	case OutcomeRetry, OutcomeRequeue:
		ev.Phase = Queued
	case OutcomeFailed:
		ev.Phase = Failed
	case OutcomeCancelled:
		ev.Phase = Cancelled
	case OutcomeExpired:
		ev.Phase = Expired
	}
	if o.Held {
		ev.Phase = Queued
	}
	j.emit(ev)
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// call runs one task, turning a panic into an error: its stack to the log,
// its message to LastError.
func call(ctx context.Context, t Task, r Run, log *slog.Logger) (err error) {
	defer func() {
		if p := recover(); p != nil {
			log.ErrorContext(ctx, "jobs: task panicked", "task", r.Task, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return t(ctx, r)
}
