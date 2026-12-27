package jobs

import (
	"context"
	"fmt"

	"github.com/epistemer/jobs/internal/hook"
)

func init() {
	hook.RunTwice = func(j any, ctx context.Context, name, key string, effects func() any) (any, any, error) {
		return j.(*Jobs).runTwice(ctx, name, key, effects)
	}
}

// runTwice is jobstest.RunTwice: two attempts of one run in one scope, as
// after a crash between a task's effect and its outcome.
func (j *Jobs) runTwice(ctx context.Context, name, key string, effects func() any) (first, second any, err error) {
	j.frozen.Store(true)
	tasks := j.tasksOf(name)
	if len(tasks) == 0 {
		return nil, nil, fmt.Errorf("jobs: no task is registered for %q", name)
	}
	lease := j.cfg.lease()
	var held []Claim
	defer func() {
		for _, h := range held {
			_ = j.store.Finish(context.WithoutCancel(ctx), h.Token, Outcome{Kind: OutcomeRequeue, Reason: ReasonShutdown})
		}
	}()
	var c Claim
	for {
		got, ok, err := j.store.Claim(ctx, []string{name}, lease)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return nil, nil, fmt.Errorf("jobs: %s/%s is not due", name, key)
		}
		if got.Run.Key == key {
			if got.Ended != 0 {
				held = append(held, got)
				return nil, nil, fmt.Errorf("jobs: %s/%s is over, and waits for its WhenFailed", name, key)
			}
			c = got
			break
		}
		held = append(held, got)
	}
	r := c.Run
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = j.cfg.maxAttempts()
	}
	if r.Schedule.kind == KindEvery && r.Schedule.timing == 0 {
		r.Schedule = r.Schedule.withTiming(j.cfg.every())
	}
	scope, err := j.store.Begin(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	tctx := scope.Context(ctx)
	attempt := func() error {
		for i, t := range tasks {
			r.Task = i + 1
			if err := call(tctx, t, r, j.log); err != nil {
				return fmt.Errorf("attempt %d, task %d: %w", r.Attempt, i+1, err)
			}
		}
		return nil
	}
	if err := attempt(); err != nil {
		_ = scope.Rollback(ctx, Outcome{Kind: OutcomeRequeue, Reason: ReasonShutdown})
		return nil, nil, err
	}
	first = effects()
	r.Attempt++
	if err := attempt(); err != nil {
		_ = scope.Rollback(ctx, Outcome{Kind: OutcomeRequeue, Reason: ReasonShutdown})
		return first, nil, err
	}
	second = effects()
	started := c.LeaseEnd.Add(-lease)
	o := Outcome{Kind: OutcomeDone}
	o.Next, _ = r.Schedule.Next(r.Schedule.At(), started, started)
	return first, second, scope.Commit(ctx, o)
}
