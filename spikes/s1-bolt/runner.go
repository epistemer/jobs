package spike

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Handler runs one claimed job.
type Handler func(ctx context.Context, r Record) error

// Runner is the brief's loop: claim, heartbeat every lease/3, handler, outcome
// written with a fresh bounded context, shutdown puts the job back.
type Runner struct {
	Store    *Store
	Handlers map[string]Handler
	Lease    time.Duration
	// Beat can be set to stop renewing (the "hung handler that stopped
	// renewing" case of S2).
	NoRenew func() bool
}

func (r *Runner) names() []string {
	out := make([]string, 0, len(r.Handlers))
	for n := range r.Handlers {
		out = append(out, n)
	}
	return out
}

// RunDue runs jobs until none is due, returning how many it ran.
func (r *Runner) RunDue(ctx context.Context) (int, error) {
	n := 0
	for ctx.Err() == nil {
		rec, ok, err := r.Store.Claim(r.names(), r.Lease)
		if err != nil || !ok {
			return n, err
		}
		r.run(ctx, rec)
		n++
	}
	return n, nil
}

func (r *Runner) run(ctx context.Context, rec Record) {
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	lost := make(chan struct{})
	wg.Add(1)
	go func() { // the heartbeat
		defer wg.Done()
		t := time.NewTicker(r.Lease / 3)
		defer t.Stop()
		for {
			select {
			case <-hctx.Done():
				return
			case <-t.C:
				if r.NoRenew != nil && r.NoRenew() {
					continue
				}
				if err := r.Store.Renew(rec.Token, rec.Name, rec.Key, r.Lease); errors.Is(err, ErrLeaseLost) {
					close(lost)
					cancel() // the handler's context ends the moment the lease is known lost
					return
				}
			}
		}
	}()
	err := r.Handlers[rec.Name](hctx, rec)
	cancel()
	wg.Wait()
	o := Outcome{Err: err, Backoff: 30 * time.Second}
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		o.Shutdown = true
	}
	select {
	case <-lost:
		return // the outcome would be refused; drop it
	default:
	}
	_ = r.Store.Finish(rec.Token, rec.Name, rec.Key, o)
}
