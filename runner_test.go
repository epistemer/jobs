package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

type conf struct {
	concurrency, attempts int
	lease, poll, shutdown time.Duration
	every                 jobs.Timing
}

func (c conf) JobsConcurrency() int               { return c.concurrency }
func (c conf) JobsLease() time.Duration           { return c.lease }
func (c conf) JobsMaxAttempts() int               { return c.attempts }
func (c conf) JobsRetryMaxBackoff() time.Duration { return 0 }
func (c conf) JobsPoll() time.Duration            { return c.poll }
func (c conf) JobsShutdownTimeout() time.Duration { return c.shutdown }
func (c conf) JobsRetention() time.Duration       { return 0 }
func (c conf) JobsScheduleEvery() jobs.Timing     { return c.every }

type fixture struct {
	clock *jobstest.Clock
	store jobs.Store
	j     *jobs.Jobs
	rec   *jobstest.Recorder
	ctx   context.Context
}

func setup(t *testing.T, c jobs.Config) *fixture {
	t.Helper()
	f := &fixture{clock: jobstest.NewClock(t0), rec: &jobstest.Recorder{}, ctx: context.Background()}
	f.store = jobstest.NewStore(f.clock)
	j, err := jobs.New(f.store, c, jobs.WithRecorder(f.rec.Record))
	if err != nil {
		t.Fatal(err)
	}
	f.j = j
	return f
}

func (f *fixture) schedule(t *testing.T, j jobs.Job) {
	t.Helper()
	if j.Schedule.IsZero() {
		j.Schedule = jobs.At(f.clock.Now())
	}
	if err := f.j.Schedule(f.ctx, j); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) state(t *testing.T, name, key string) jobs.State {
	t.Helper()
	st, err := f.j.Get(f.ctx, name, key)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func phases(evs []jobs.Event) string {
	var b []string
	for _, e := range evs {
		s := e.Phase.String()
		if e.Reason != "" {
			s += "(" + e.Reason + ")"
		}
		b = append(b, s)
	}
	return strings.Join(b, " ")
}

func TestDoneAndEvents(t *testing.T) {
	f := setup(t, nil)
	var got jobs.Run
	f.j.Handle("mail", func(_ context.Context, r jobs.Run) error { got = r; return nil })
	f.schedule(t, jobs.Job{Name: "mail", Key: "1", Payload: []byte("hi")})
	if n := jobstest.RunDue(t, f.j); n != 1 {
		t.Fatalf("%d runs", n)
	}
	jobstest.AssertRan(t, f.j, "mail", "1")
	if got.Attempt != 1 || got.Task != 1 || string(got.Payload) != "hi" || got.MaxAttempts != jobs.DefaultMaxAttempts ||
		got.IdempotencyKey != "mail/1/"+got.ID || len(got.ID) != 32 || !got.ScheduledAt.Equal(t0) {
		t.Errorf("run: %+v", got)
	}
	if p := phases(f.rec.Events()); p != "queued running done" {
		t.Errorf("events: %s", p)
	}
	for _, e := range f.rec.Events() {
		if e.Name != "mail" || e.Key != "1" || e.RunID != got.ID || !e.Time.Equal(t0) {
			t.Errorf("event %+v", e)
		}
	}
}

func TestTasksRunInOrderAndFirstErrorStops(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	var order []int
	task := func(i int, err error) jobs.Task {
		return func(_ context.Context, r jobs.Run) error {
			if r.Task != i {
				t.Errorf("task %d got Task %d", i, r.Task)
			}
			order = append(order, i)
			return err
		}
	}
	f.j.Handle("a", task(1, nil), task(2, errors.New("two")), task(3, nil))
	f.schedule(t, jobs.Job{Name: "a", Key: "1"})
	jobstest.RunDue(t, f.j)
	if fmt.Sprint(order) != "[1 2]" {
		t.Errorf("order %v", order)
	}
	jobstest.AssertFailed(t, f.j, "a", "1", "two")
	evs := f.rec.Events()
	if last := evs[len(evs)-1]; last.Task != 2 || last.Phase != jobs.Failed || last.Reason != jobs.ReasonTransient {
		t.Errorf("last event %+v", last)
	}
}

func TestRetryBackoffAndRetryAfter(t *testing.T) {
	f := setup(t, conf{attempts: 4})
	calls := 0
	f.j.Handle("r", func(context.Context, jobs.Run) error {
		calls++
		if calls == 2 {
			return jobs.RetryAfter(10*time.Minute, errors.New("rate limited"))
		}
		return errors.New("down")
	})
	f.schedule(t, jobs.Job{Name: "r", Key: "1"})
	jobstest.RunDue(t, f.j)
	st := f.state(t, "r", "1")
	wait := st.AvailableAt.Sub(t0)
	if st.Phase != jobs.Queued || st.LastError != "down" || wait < 15*time.Second || wait > 30*time.Second {
		t.Fatalf("first retry: %+v (wait %v)", st, wait)
	}
	if n := jobstest.RunDue(t, f.j); n != 0 {
		t.Error("ran before its retry")
	}
	f.clock.Advance(wait)
	jobstest.RunDue(t, f.j)
	st = f.state(t, "r", "1")
	if wait := st.AvailableAt.Sub(f.clock.Now()); wait != 10*time.Minute {
		t.Errorf("RetryAfter's wait %v, want 10m (more than the 30–60 s backoff)", wait)
	}
	f.clock.Advance(10 * time.Minute)
	jobstest.RunDue(t, f.j)
	st = f.state(t, "r", "1")
	if wait := st.AvailableAt.Sub(f.clock.Now()); wait < 60*time.Second || wait > 120*time.Second || st.Attempts != 3 {
		t.Errorf("third retry: %v after attempt %d", wait, st.Attempts)
	}
	f.clock.Advance(2 * time.Minute)
	jobstest.RunDue(t, f.j)
	jobstest.AssertFailed(t, f.j, "r", "1", "down")
	if calls != 4 {
		t.Errorf("%d calls, want MaxAttempts 4", calls)
	}
}

func TestPermanentPanicAndTimeout(t *testing.T) {
	f := setup(t, conf{attempts: 5})
	f.j.Handle("perm", func(context.Context, jobs.Run) error { return jobs.Permanent(errors.New("refused")) })
	f.j.Handle("panic", func(context.Context, jobs.Run) error { panic("oops") })
	f.j.Handle("slow", func(ctx context.Context, _ jobs.Run) error { <-ctx.Done(); return ctx.Err() })
	f.schedule(t, jobs.Job{Name: "perm", Key: "1"})
	f.schedule(t, jobs.Job{Name: "panic", Key: "1"})
	f.schedule(t, jobs.Job{Name: "slow", Key: "1", Timeout: 20 * time.Millisecond})
	if n := jobstest.RunDue(t, f.j); n != 3 {
		t.Errorf("%d runs", n)
	}
	jobstest.AssertFailed(t, f.j, "perm", "1", "refused")
	if st := f.state(t, "panic", "1"); st.Phase != jobs.Queued || st.LastError != "panic: oops" {
		t.Errorf("panic: %+v", st)
	}
	if st := f.state(t, "slow", "1"); st.Phase != jobs.Queued || !strings.Contains(st.LastError, "deadline") {
		t.Errorf("timeout: %+v", st)
	}
	reasons := map[string]string{}
	for _, e := range f.rec.Events() {
		if e.Reason != "" {
			reasons[e.Name] = e.Reason
		}
	}
	if reasons["perm"] != jobs.ReasonPermanent || reasons["panic"] != jobs.ReasonTransient || reasons["slow"] != jobs.ReasonTimeout {
		t.Errorf("reasons %v", reasons)
	}
	if jobs.Permanent(nil) != nil || jobs.RetryAfter(time.Second, nil) != nil || jobs.IsPermanent(errors.New("x")) {
		t.Error("nil errors")
	}
	if !jobs.IsPermanent(fmt.Errorf("wrapped: %w", jobs.Permanent(errors.New("x")))) {
		t.Error("a wrapped Permanent")
	}
}

func TestLeaseLostCancelsTheTasks(t *testing.T) {
	f := setup(t, conf{lease: 30 * time.Millisecond})
	started := make(chan struct{})
	var cause atomic.Value
	f.j.Handle("long", func(ctx context.Context, _ jobs.Run) error {
		close(started)
		<-ctx.Done()
		cause.Store(ctx.Err())
		return ctx.Err()
	})
	f.schedule(t, jobs.Job{Name: "long", Key: "1"})
	done := make(chan struct{})
	go func() { jobstest.RunDue(t, f.j); close(done) }()
	<-started
	time.Sleep(50 * time.Millisecond) // the heartbeat renews meanwhile
	if st := f.state(t, "long", "1"); st.Phase != jobs.Running {
		t.Fatalf("the heartbeat lost the lease: %+v", st)
	}
	// Another process takes over. A renewal that lands between Advance and
	// Claim gives the lease a fresh end, so move the clock again until the
	// claim gets in first.
	var c jobs.Claim
	for i := 0; ; i++ {
		f.clock.Advance(time.Hour)
		var ok bool
		var err error
		c, ok, err = f.store.Claim(f.ctx, []string{"long"}, time.Hour)
		if err != nil || (!ok && i == 100) {
			t.Fatal("no takeover", err)
		}
		if ok {
			break
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the tasks kept running after the lease was lost")
	}
	if cause.Load() != context.Canceled {
		t.Errorf("ctx: %v", cause.Load())
	}
	if st := f.state(t, "long", "1"); st.Phase != jobs.Running || st.Attempts != 2 {
		t.Errorf("the lost run wrote its outcome: %+v", st)
	}
	if err := f.store.Finish(f.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeDone}); err != nil {
		t.Errorf("the new owner's outcome: %v", err)
	}
}

func TestCancelRunningFromOutside(t *testing.T) {
	f := setup(t, nil)
	started := make(chan struct{})
	f.j.Handle("long", func(ctx context.Context, _ jobs.Run) error { close(started); <-ctx.Done(); return ctx.Err() })
	f.schedule(t, jobs.Job{Name: "long", Key: "1"})
	done := make(chan struct{})
	go func() { jobstest.RunDue(t, f.j); close(done) }()
	<-started
	if err := f.j.Cancel(f.ctx, "long", "1"); err != nil {
		t.Fatal(err)
	}
	<-done
	jobstest.AssertPhase(t, f.j, "long", "1", jobs.Cancelled)
	if err := f.j.Cancel(f.ctx, "none", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("Cancel of nothing: %v", err)
	}
	f.schedule(t, jobs.Job{Name: "long", Key: "2", Schedule: jobs.At(t0.Add(time.Hour))})
	if err := f.j.Cancel(f.ctx, "long", "2"); err != nil {
		t.Fatal(err)
	}
	jobstest.AssertPhase(t, f.j, "long", "2", jobs.Cancelled)
}

func TestScheduleValidation(t *testing.T) {
	f := setup(t, nil)
	long := strings.Repeat("k", 128)
	for _, c := range []struct {
		job  jobs.Job
		want error
	}{
		{jobs.Job{Name: "", Key: "1", Schedule: jobs.At(t0)}, jobs.ErrInvalid},
		{jobs.Job{Name: strings.Repeat("n", 65), Key: "1", Schedule: jobs.At(t0)}, jobs.ErrInvalid},
		{jobs.Job{Name: "a/b", Key: "1", Schedule: jobs.At(t0)}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: long + "k", Schedule: jobs.At(t0)}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1"}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1", Schedule: jobs.Every(0)}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1", Schedule: jobs.Every(time.Hour, jobs.Timed(7))}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(t0), MaxAttempts: -1}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(t0), Timeout: -1}, jobs.ErrInvalid},
		{jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(t0), Payload: make([]byte, jobs.MaxPayload+1)}, jobs.ErrPayloadTooLarge},
	} {
		if err := f.j.Schedule(f.ctx, c.job); !errors.Is(err, c.want) {
			t.Errorf("%q/%q: %v, want %v", c.job.Name, c.job.Key, err, c.want)
		}
	}
	name := strings.Repeat("N", 64) + ""
	if err := f.j.Schedule(f.ctx, jobs.Job{Name: name, Key: long, Schedule: jobs.At(t0), Payload: make([]byte, jobs.MaxPayload)}); err != nil {
		t.Fatal(err)
	}
	st := f.state(t, name, long)
	if k := jobs.IdempotencyKey(name, long, st.RunID); len(k) > 229 {
		t.Errorf("the longest idempotency key is %d bytes", len(k))
	}
	// An Every schedule takes jobs.schedule.every when it has no Timed option.
	g := setup(t, conf{every: jobs.AfterFinish})
	g.schedule(t, jobs.Job{Name: "e", Key: "1", Schedule: jobs.Every(time.Hour)})
	if tm := g.state(t, "e", "1").Schedule.Timing(); tm != jobs.AfterFinish {
		t.Errorf("timing %v", tm)
	}
}

func TestHandlePanics(t *testing.T) {
	f := setup(t, nil)
	ok := func(context.Context, jobs.Run) error { return nil }
	f.j.Handle("a", ok)
	for name, fn := range map[string]func(){
		"duplicate": func() { f.j.Handle("a", ok) },
		"invalid":   func() { f.j.Handle("a b", ok) },
		"nil":       func() { f.j.Handle("b", nil) },
		"after":     func() { jobstest.RunDue(t, f.j); f.j.Handle("c", ok) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			fn()
		}()
	}
}

func TestRunLoop(t *testing.T) {
	f := setup(t, conf{concurrency: 2, poll: time.Hour, shutdown: time.Second})
	ran := make(chan string, 10)
	f.j.Handle("a", func(_ context.Context, r jobs.Run) error { ran <- r.Key; return nil })
	ctx, cancel := context.WithCancel(f.ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.j.Run(ctx) }()
	time.Sleep(10 * time.Millisecond)
	if err := f.j.Run(ctx); !errors.Is(err, jobs.ErrAlreadyRunning) {
		t.Errorf("second Run: %v", err)
	}
	for i := range 3 { // Schedule wakes the loop, though its poll is an hour
		f.schedule(t, jobs.Job{Name: "a", Key: fmt.Sprint(i)})
	}
	for range 3 {
		select {
		case <-ran:
		case <-time.After(5 * time.Second):
			t.Fatal("the loop did not run a scheduled job")
		}
	}
	cancel()
	if err := <-errc; err != nil {
		t.Errorf("Run: %v", err)
	}
}

func TestShutdown(t *testing.T) {
	f := setup(t, conf{poll: time.Hour, shutdown: 2 * time.Second})
	started := make(chan struct{})
	f.j.Handle("a", func(ctx context.Context, _ jobs.Run) error { close(started); <-ctx.Done(); return ctx.Err() })
	f.schedule(t, jobs.Job{Name: "a", Key: "1"})
	ctx, cancel := context.WithCancel(f.ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.j.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; err != nil {
		t.Errorf("Run: %v", err)
	}
	if st := f.state(t, "a", "1"); st.Phase != jobs.Queued || st.Attempts != 0 {
		t.Errorf("a run cut off by shutdown: %+v", st)
	}

	g := setup(t, conf{poll: time.Hour, shutdown: 20 * time.Millisecond})
	release := make(chan struct{})
	defer close(release)
	started2 := make(chan struct{})
	g.j.Handle("stubborn", func(context.Context, jobs.Run) error { close(started2); <-release; return nil })
	g.schedule(t, jobs.Job{Name: "stubborn", Key: "1"})
	ctx2, cancel2 := context.WithCancel(g.ctx)
	go func() { errc <- g.j.Run(ctx2) }()
	<-started2
	cancel2()
	if err := <-errc; !errors.Is(err, jobs.ErrShutdownTimeout) {
		t.Errorf("a run that outlived the wait: %v", err)
	}
}

func TestEveryTimings(t *testing.T) {
	f := setup(t, nil)
	f.j.Handle("tick", func(context.Context, jobs.Run) error { return nil })
	f.schedule(t, jobs.Job{Name: "tick", Key: "a", Schedule: jobs.Every(time.Hour)})
	f.schedule(t, jobs.Job{Name: "tick", Key: "s", Schedule: jobs.Every(time.Hour, jobs.Timed(jobs.AfterStart), jobs.Starting(t0.Add(time.Minute)))})
	if n := jobstest.RunDue(t, f.j); n != 1 {
		t.Errorf("%d runs; the AfterStart one isn't due", n)
	}
	if st := f.state(t, "tick", "a"); !st.ScheduledAt.Equal(t0.Add(time.Hour)) {
		t.Errorf("anchored next %v", st.ScheduledAt)
	}
	f.clock.Advance(90 * time.Second)
	jobstest.RunDue(t, f.j)
	if st := f.state(t, "tick", "s"); !st.ScheduledAt.Equal(t0.Add(90*time.Second + time.Hour)) {
		t.Errorf("after_start next %v", st.ScheduledAt.Sub(t0))
	}
}

func TestRunTwice(t *testing.T) {
	f := setup(t, nil)
	sent := map[string]bool{}
	f.j.Handle("send", func(_ context.Context, r jobs.Run) error { sent[r.IdempotencyKey] = true; return nil })
	f.schedule(t, jobs.Job{Name: "send", Key: "other"})
	f.schedule(t, jobs.Job{Name: "send", Key: "1"})
	jobstest.RunTwice(t, f.j, "send", "1", func() any { return len(sent) })
	jobstest.AssertRan(t, f.j, "send", "1")
	if st := f.state(t, "send", "other"); st.Phase != jobs.Queued || st.Attempts != 0 {
		t.Errorf("a job claimed on the way: %+v", st)
	}

	count := 0
	g := setup(t, nil)
	g.j.Handle("count", func(context.Context, jobs.Run) error { count++; return nil })
	g.schedule(t, jobs.Job{Name: "count", Key: "1"})
	ft := &fakeT{TB: t}
	jobstest.RunTwice(ft, g.j, "count", "1", func() any { return count })
	if !ft.failed {
		t.Error("RunTwice missed a task that isn't idempotent")
	}
}

type fakeT struct {
	testing.TB
	failed bool
}

func (f *fakeT) Helper()                   {}
func (f *fakeT) Errorf(string, ...any)     { f.failed = true }
func (f *fakeT) Fatalf(s string, a ...any) { f.failed = true; f.TB.Fatalf(s, a...) }
