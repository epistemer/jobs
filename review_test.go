package jobs_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

// A job whose cancel was requested while another runner held it isn't run
// again when its lease ends: the next claim finishes it Cancelled.
func TestCancelledJobIsNotRunOnTakeover(t *testing.T) {
	f := setup(t, nil)
	var ran atomic.Int32
	f.j.Handle("a", func(context.Context, jobs.Run) error { ran.Add(1); return nil })
	f.schedule(t, jobs.Job{Name: "a", Key: "1"})
	// Another process claims it, then dies.
	if _, ok, err := f.store.Claim(f.ctx, []string{"a"}, time.Minute); err != nil || !ok {
		t.Fatal("claim", err)
	}
	if err := f.j.Cancel(f.ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(time.Hour)
	jobstest.RunDue(t, f.j)
	if n := ran.Load(); n != 0 {
		t.Errorf("the cancelled job ran %d times", n)
	}
	jobstest.AssertPhase(t, f.j, "a", "1", jobs.Cancelled)
	if got := phases(f.rec.Events()); got != "queued cancelled(cancelled)" {
		t.Errorf("events: %s", got)
	}
}

// After Run returns ErrShutdownTimeout, the run it gave up on stops renewing
// its lease, so another runner can take the job over.
func TestShutdownTimeoutFreesTheLease(t *testing.T) {
	f := setup(t, conf{poll: time.Hour, lease: 30 * time.Millisecond, shutdown: 20 * time.Millisecond})
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{})
	f.j.Handle("stubborn", func(context.Context, jobs.Run) error { close(started); <-release; return nil })
	f.schedule(t, jobs.Job{Name: "stubborn", Key: "1"})
	ctx, cancel := context.WithCancel(f.ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.j.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; !errors.Is(err, jobs.ErrShutdownTimeout) {
		t.Fatalf("Run: %v", err)
	}
	time.Sleep(50 * time.Millisecond) // a heartbeat would renew meanwhile
	f.clock.Advance(time.Hour)
	time.Sleep(50 * time.Millisecond) // and again, past the new now
	if _, ok, err := f.store.Claim(f.ctx, []string{"stubborn"}, time.Minute); err != nil || !ok {
		t.Errorf("the lease of the abandoned run was still renewed: %v", err)
	}
}

// beginFails ends the runner's context as Begin starts, as a shutdown that
// lands between Claim and Begin would.
type beginFails struct {
	jobs.Store
	cancel context.CancelFunc
}

func (b beginFails) Begin(ctx context.Context, c jobs.Claim) (jobs.Scope, error) {
	b.cancel()
	<-ctx.Done()
	return nil, ctx.Err()
}

// A shutdown between Claim and Begin queues the run again without spending
// an attempt, so a MaxAttempts 1 job doesn't fail.
func TestShutdownBeforeBeginKeepsTheAttempt(t *testing.T) {
	clock := jobstest.NewClock(t0)
	store := jobstest.NewStore(clock)
	ctx, cancel := context.WithCancel(context.Background())
	j, err := jobs.New(beginFails{store, cancel}, conf{attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	var ran atomic.Int32
	j.Handle("a", func(context.Context, jobs.Run) error { ran.Add(1); return nil })
	if err := j.Schedule(context.Background(), jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(t0), MaxAttempts: 1}); err != nil {
		t.Fatal(err)
	}
	_, _ = j.RunDue(ctx)
	st, err := j.Get(context.Background(), "a", "1")
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != jobs.Queued || st.Attempts != 0 || ran.Load() != 0 {
		t.Errorf("after a shutdown before Begin: %+v, ran %d", st, ran.Load())
	}
}

// A task that sees its run cancelled stops the run: the next task doesn't
// start.
func TestNoTaskAfterCancel(t *testing.T) {
	f := setup(t, nil)
	var second atomic.Bool
	f.j.Handle("a",
		func(ctx context.Context, r jobs.Run) error { return f.j.Cancel(ctx, r.Name, r.Key) },
		func(context.Context, jobs.Run) error { second.Store(true); return nil })
	f.schedule(t, jobs.Job{Name: "a", Key: "1"})
	jobstest.RunDue(t, f.j)
	if second.Load() {
		t.Error("the second task ran after the run was cancelled")
	}
	jobstest.AssertPhase(t, f.j, "a", "1", jobs.Cancelled)
}
