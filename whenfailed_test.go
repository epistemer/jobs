package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

var (
	kindTold    = jobs.Declare("test.told")
	kindUntold  = jobs.Declare("test.untold")
	kindForeign = jobs.Declare("test.foreign")
)

// told is a kind's WhenFailed func that keeps what it was told, and answers
// with the errors in answers first.
type told struct {
	runs    []jobs.Run
	ends    []jobs.State
	answers []error
}

func (w *told) f(_ context.Context, r jobs.Run, s jobs.State) error {
	w.runs, w.ends = append(w.runs, r), append(w.ends, s)
	if len(w.answers) == 0 {
		return nil
	}
	err := w.answers[0]
	w.answers = w.answers[1:]
	return err
}

func (w *told) want(t *testing.T, n int) {
	t.Helper()
	if len(w.ends) != n {
		t.Fatalf("WhenFailed was called %d times, want %d: %+v", len(w.ends), n, w.ends)
	}
}

func failing(err error) jobs.Task { return func(context.Context, jobs.Run) error { return err } }

// Only the last attempt is a failure for good.
func TestWhenFailedAfterTheLastAttempt(t *testing.T) {
	f := setup(t, conf{attempts: 2})
	var w told
	f.j.HandleKind(kindTold, failing(errors.New("mailbox full")))
	f.j.WhenFailed(kindTold, w.f)
	job := kindTold.Job("1", jobs.At(t0))
	job.Payload = []byte("p")
	f.schedule(t, job)
	jobstest.RunDue(t, f.j)
	w.want(t, 0)
	f.clock.Advance(time.Hour)
	jobstest.RunDue(t, f.j)
	w.want(t, 1)
	r, s := w.runs[0], w.ends[0]
	if r.Key != "1" || string(r.Payload) != "p" || r.Attempt != 2 || r.Task != 0 || r.ID == "" {
		t.Errorf("run: %+v", r)
	}
	if s.Phase != jobs.Failed || s.LastError != "mailbox full" || s.Attempts != 2 || s.RunID != r.ID || s.Name != kindTold.Name() ||
		s.Finished.Before(f.clock.Now()) || !s.ScheduledAt.Equal(t0) {
		t.Errorf("state: %+v", s)
	}
	jobstest.AssertFailed(t, f.j, kindTold.Name(), "1", "mailbox full")
	if got := phases(f.rec.Events()); got != "queued running queued(transient) running failed(transient)" {
		t.Errorf("events: %s", got)
	}
}

// Permanent and an attempt that never came back end a run too.
func TestWhenFailedPermanentAndSpent(t *testing.T) {
	f := setup(t, conf{attempts: 5})
	var w told
	f.j.HandleKind(kindTold, failing(jobs.Permanent(errors.New("no such address"))))
	f.j.WhenFailed(kindTold, w.f)
	f.schedule(t, kindTold.Job("1", jobs.At(t0)))
	jobstest.RunDue(t, f.j)
	w.want(t, 1)
	if w.ends[0].LastError != "no such address" || w.ends[0].Attempts != 1 {
		t.Errorf("permanent: %+v", w.ends[0])
	}

	spent := kindTold.Job("2", jobs.At(t0))
	spent.MaxAttempts = 1
	f.schedule(t, spent)
	if _, ok, err := f.store.Claim(f.ctx, []string{kindTold.Name()}, time.Minute); err != nil || !ok {
		t.Fatal("claim", err)
	}
	f.clock.Advance(time.Hour) // the process that held it died
	jobstest.RunDue(t, f.j)
	w.want(t, 2)
	if w.runs[1].Key != "2" || !strings.Contains(w.ends[1].LastError, "did not finish") {
		t.Errorf("spent: %+v", w.ends[1])
	}
	jobstest.AssertPhase(t, f.j, kindTold.Name(), "2", jobs.Failed)
}

func TestWhenFailedExpired(t *testing.T) {
	f := setup(t, nil)
	w := told{answers: []error{errors.New("the database is away")}}
	ran := false
	f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error { ran = true; return nil })
	f.j.WhenFailed(kindTold, w.f)
	late := kindTold.Job("1", jobs.At(t0))
	late.NotAfter = t0.Add(time.Minute)
	f.schedule(t, late)
	for range 2 { // the first time f fails: the job still never runs late
		f.clock.Advance(2 * jobs.DefaultRetryMaxBackoff)
		jobstest.RunDue(t, f.j)
	}
	w.want(t, 2)
	for _, s := range w.ends {
		if s.Phase != jobs.Expired || s.Attempts != 0 {
			t.Errorf("state: %+v", s)
		}
	}
	if ran {
		t.Error("an expired job ran")
	}
	jobstest.AssertPhase(t, f.j, kindTold.Name(), "1", jobs.Expired)
	if got := phases(f.rec.Events()); got != "queued queued(expired) expired(expired)" {
		t.Errorf("events: %s", got)
	}
}

// A func that fails, or panics, holds the run's end back: it is asked again after
// jobs.retry.max_backoff, with the run's own error, and the tasks don't run again.
func TestWhenFailedIsTriedAgain(t *testing.T) {
	for name, fail := range map[string]func() error{
		"error": func() error { return errors.New("the database is away") },
		"panic": func() error { panic("a bug") },
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, conf{attempts: 3})
			attempts := 0
			f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error {
				attempts++
				return jobs.Permanent(errors.New("no such address"))
			})
			var w told
			f.j.WhenFailed(kindTold, func(ctx context.Context, r jobs.Run, s jobs.State) error {
				_ = w.f(ctx, r, s)
				if len(w.ends) < 3 {
					return fail()
				}
				return nil
			})
			f.schedule(t, kindTold.Job("1", jobs.At(t0)))
			jobstest.RunDue(t, f.j)
			st := f.state(t, kindTold.Name(), "1")
			if st.Phase != jobs.Queued || st.LastError != "no such address" || st.Attempts != 1 ||
				st.AvailableAt.Sub(f.clock.Now()) != jobs.DefaultRetryMaxBackoff {
				t.Errorf("held: %+v", st)
			}
			for range 2 {
				f.clock.Advance(jobs.DefaultRetryMaxBackoff)
				jobstest.RunDue(t, f.j)
			}
			w.want(t, 3)
			if attempts != 1 {
				t.Errorf("the tasks ran %d times", attempts)
			}
			for i, s := range w.ends {
				if s.LastError != "no such address" || s.Attempts != 1 || s.Phase != jobs.Failed || s.RunID != st.RunID {
					t.Errorf("call %d: %+v", i+1, s)
				}
			}
			jobstest.AssertFailed(t, f.j, kindTold.Name(), "1", "no such address")
			if got := phases(f.rec.Events()); got != "queued running queued(permanent) queued(permanent) failed(permanent)" {
				t.Errorf("events: %s", got)
			}
		})
	}
}

// Every failed run of an Every job is told, and the schedule goes on, also after
// an end that had to wait, and with the attempts the job was given.
func TestWhenFailedEvery(t *testing.T) {
	f := setup(t, nil)
	attempts := 0
	f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error { attempts++; return errors.New("nope") })
	w := told{answers: []error{nil, errors.New("away")}} // the second run's end has to wait
	f.j.WhenFailed(kindTold, w.f)
	const day = 24 * time.Hour
	tick := kindTold.Job("all", jobs.Every(day, jobs.Starting(t0)))
	tick.MaxAttempts = 1
	f.schedule(t, tick)
	for i, at := range []time.Duration{0, day, day + jobs.DefaultRetryMaxBackoff, 2 * day} {
		f.clock.Advance(t0.Add(at).Sub(f.clock.Now()))
		jobstest.RunDue(t, f.j)
		w.want(t, i+1)
	}
	if attempts != 3 {
		t.Errorf("%d attempts, want one for each of three runs", attempts)
	}
	if a, b, c, d := w.ends[0].RunID, w.ends[1].RunID, w.ends[2].RunID, w.ends[3].RunID; a == b || b != c || c == d {
		t.Errorf("run ids %s %s %s %s: want the second and third alike", a, b, c, d)
	}
	if st := f.state(t, kindTold.Name(), "all"); st.Phase != jobs.Queued || !st.ScheduledAt.Equal(t0.Add(3*day)) {
		t.Errorf("the schedule: %+v", st)
	}
}

// Whoever cancels a job writes its record: the func isn't called, not when the
// cancel lands while it runs, and not for a run that waits for it.
func TestWhenFailedNotForCancelled(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	f.j.HandleKind(kindTold, failing(errors.New("nope")))
	calls := 0
	f.j.WhenFailed(kindTold, func(ctx context.Context, r jobs.Run, s jobs.State) error {
		calls++
		if r.Key == "held" {
			return errors.New("away")
		}
		return f.j.CancelKind(ctx, kindTold, r.Key)
	})
	for _, key := range []string{"meanwhile", "held"} {
		f.schedule(t, kindTold.Job(key, jobs.At(f.clock.Now())))
		jobstest.RunDue(t, f.j)
	}
	jobstest.AssertPhase(t, f.j, kindTold.Name(), "meanwhile", jobs.Cancelled)
	if err := f.j.CancelKind(f.ctx, kindTold, "held"); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(24 * time.Hour)
	jobstest.RunDue(t, f.j)
	jobstest.AssertPhase(t, f.j, kindTold.Name(), "held", jobs.Cancelled)
	if calls != 2 {
		t.Errorf("%d calls", calls)
	}
}

// Without a func, and for a run that succeeds, nothing changes.
func TestWhenFailedOnlyForItsKind(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	var w told
	f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error { return nil })
	f.j.HandleKind(kindUntold, failing(errors.New("nope")))
	f.j.WhenFailed(kindTold, w.f)
	f.schedule(t, kindTold.Job("1", jobs.At(t0)))
	f.schedule(t, kindUntold.Job("1", jobs.At(t0)))
	jobstest.RunDue(t, f.j)
	w.want(t, 0)
	jobstest.AssertRan(t, f.j, kindTold.Name(), "1")
	jobstest.AssertFailed(t, f.j, kindUntold.Name(), "1", "nope")
}

// A release that no longer has the func ends the runs that waited for it.
func TestWhenFailedRemoved(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	f.j.HandleKind(kindTold, failing(errors.New("nope")))
	f.j.WhenFailed(kindTold, failedAlways)
	f.schedule(t, kindTold.Job("1", jobs.At(t0)))
	jobstest.RunDue(t, f.j)
	next, err := jobs.New(f.store, conf{attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	next.HandleKind(kindTold, func(context.Context, jobs.Run) error { t.Error("the run is over, and ran again"); return nil })
	f.clock.Advance(24 * time.Hour)
	jobstest.RunDue(t, next)
	jobstest.AssertFailed(t, next, kindTold.Name(), "1", "nope")
}

func failedAlways(context.Context, jobs.Run, jobs.State) error { return errors.New("away") }

func TestWhenFailedPanics(t *testing.T) {
	ok := func(context.Context, jobs.Run, jobs.State) error { return nil }
	for name, c := range map[string]struct {
		f    func(j *jobs.Jobs)
		want string
	}{
		"zero kind":      {func(j *jobs.Jobs) { j.WhenFailed(jobs.Kind{}, ok) }, "zero Kind"},
		"nil func":       {func(j *jobs.Jobs) { j.WhenFailed(kindTold, nil) }, "nil func"},
		"no handler yet": {func(j *jobs.Jobs) { j.WhenFailed(kindForeign, ok) }, "before HandleKind"},
		"twice":          {func(j *jobs.Jobs) { j.WhenFailed(kindTold, ok); j.WhenFailed(kindTold, ok) }, "twice"},
		"after RunDue": {func(j *jobs.Jobs) {
			_, _ = j.RunDue(context.Background())
			j.WhenFailed(kindTold, ok)
		}, "after Run"},
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, nil)
			f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error { return nil })
			defer func() {
				if p := fmt.Sprint(recover()); !strings.Contains(p, c.want) {
					t.Errorf("panic %q, want one with %q", p, c.want)
				}
			}()
			c.f(f.j)
		})
	}
}

// An error of the func is the func's alone: one that wraps a store's own errors, from
// another job it touched, doesn't drop the run's end and doesn't cancel the job.
func TestWhenFailedErrorsAreNotTheStores(t *testing.T) {
	for _, err := range []error{jobs.ErrLeaseLost, jobs.ErrCancelRequested} {
		t.Run(err.Error(), func(t *testing.T) {
			f := setup(t, conf{attempts: 3})
			attempts := 0
			f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error { attempts++; return jobs.Permanent(errors.New("boom")) })
			w := told{answers: []error{fmt.Errorf("another job: %w", err)}}
			f.j.WhenFailed(kindTold, w.f)
			f.schedule(t, kindTold.Job("1", jobs.At(t0)))
			jobstest.RunDue(t, f.j)
			if st := f.state(t, kindTold.Name(), "1"); st.Phase != jobs.Queued || st.AvailableAt.Sub(f.clock.Now()) != jobs.DefaultRetryMaxBackoff {
				t.Errorf("not held: %+v", st)
			}
			f.clock.Advance(jobs.DefaultRetryMaxBackoff)
			jobstest.RunDue(t, f.j)
			w.want(t, 2)
			jobstest.AssertFailed(t, f.j, kindTold.Name(), "1", "boom")
			if attempts != 1 {
				t.Errorf("the tasks ran %d times", attempts)
			}
		})
	}
}

// A process that dies while the func runs doesn't have the tasks run after all: not
// those of a job past its NotAfter, and not again those of a Permanent run.
func TestWhenFailedSurvivesAStop(t *testing.T) {
	for name, want := range map[string]int{"expired": 0, "permanent": 1, "spent": 1} {
		t.Run(name, func(t *testing.T) {
			f := setup(t, conf{attempts: map[bool]int{true: 1, false: 3}[name == "spent"]})
			attempts := 0
			f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error {
				attempts++
				if name == "permanent" {
					return jobs.Permanent(errors.New("boom"))
				}
				return errors.New("boom")
			})
			var w told
			f.j.WhenFailed(kindTold, func(ctx context.Context, r jobs.Run, s jobs.State) error {
				_ = w.f(ctx, r, s)
				if len(w.ends) == 1 {
					runtime.Goexit() // the process stops here
				}
				return nil
			})
			job := kindTold.Job("1", jobs.At(t0))
			if name == "expired" {
				job.NotAfter = t0.Add(time.Minute)
			}
			f.schedule(t, job)
			f.clock.Advance(time.Hour)
			died := make(chan struct{})
			go func() {
				defer close(died)
				_, _ = f.j.RunDue(f.ctx)
			}()
			<-died
			f.clock.Advance(time.Hour)
			jobstest.RunDue(t, f.j)
			w.want(t, 2)
			if attempts != want {
				t.Errorf("the tasks ran %d times, want %d", attempts, want)
			}
			end := map[bool]jobs.Phase{true: jobs.Expired, false: jobs.Failed}[name == "expired"]
			for i, s := range w.ends {
				if s.Phase != end {
					t.Errorf("call %d: %+v", i+1, s)
				}
			}
			jobstest.AssertPhase(t, f.j, kindTold.Name(), "1", end)
		})
	}
}

// An expired run has no error of its own: the last one's isn't passed for it.
func TestWhenFailedExpiredHasNoError(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	f.j.HandleKind(kindTold, failing(errors.New("boom")))
	w := told{answers: []error{nil, errors.New("away")}}
	f.j.WhenFailed(kindTold, w.f)
	const day = 24 * time.Hour
	job := kindTold.Job("1", jobs.Every(day, jobs.Starting(t0)))
	job.NotAfter = t0.Add(time.Hour)
	f.schedule(t, job)
	jobstest.RunDue(t, f.j) // fails, and leaves its error on the job
	for range 2 {
		f.clock.Advance(day)
		jobstest.RunDue(t, f.j)
	}
	w.want(t, 3)
	for i, s := range w.ends[1:] {
		if s.Phase != jobs.Expired || s.LastError != "" || s.Attempts != 0 || w.runs[i+1].Attempt != 0 {
			t.Errorf("call %d: %+v of attempt %d", i+1, s, w.runs[i+1].Attempt)
		}
	}
}

// The reason of an end that had to wait is still that the last attempt never came back.
func TestWhenFailedKeepsLeaseLost(t *testing.T) {
	f := setup(t, conf{attempts: 1})
	f.j.HandleKind(kindTold, failing(errors.New("unused")))
	w := told{answers: []error{errors.New("away")}}
	f.j.WhenFailed(kindTold, w.f)
	f.schedule(t, kindTold.Job("1", jobs.At(t0)))
	if _, ok, err := f.store.Claim(f.ctx, []string{kindTold.Name()}, time.Minute); err != nil || !ok { // it never comes back
		t.Fatal("claim", err)
	}
	for range 2 {
		f.clock.Advance(2 * jobs.DefaultRetryMaxBackoff)
		jobstest.RunDue(t, f.j)
	}
	w.want(t, 2)
	if got := phases(f.rec.Events()); got != "queued queued(lease_lost) failed(lease_lost)" {
		t.Errorf("events: %s", got)
	}
}

// A run that Run gave up on at shutdown leaves its end to the next process: the func
// isn't started any more, the lease isn't renewed, and the tasks don't run again.
func TestWhenFailedNotAfterTheShutdownTimeout(t *testing.T) {
	f := setup(t, conf{attempts: 1, poll: time.Hour, lease: time.Hour, shutdown: 20 * time.Millisecond})
	release, started, over := make(chan struct{}), make(chan struct{}), make(chan struct{})
	attempts := 0
	f.j.HandleKind(kindTold, func(context.Context, jobs.Run) error {
		attempts++
		close(started)
		<-release
		return errors.New("boom")
	})
	var w told
	f.j.WhenFailed(kindTold, w.f)
	f.schedule(t, kindTold.Job("1", jobs.At(t0)))
	ctx, cancel := context.WithCancel(f.ctx)
	errc := make(chan error, 1)
	go func() { errc <- f.j.Run(ctx) }()
	<-started
	cancel()
	if err := <-errc; !errors.Is(err, jobs.ErrShutdownTimeout) {
		t.Fatalf("Run: %v", err)
	}
	close(release)
	go func() {
		defer close(over)
		for range 200 {
			if f.state(t, kindTold.Name(), "1").Phase != jobs.Running {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	<-over
	w.want(t, 0)
	if st := f.state(t, kindTold.Name(), "1"); st.Phase != jobs.Queued || st.AvailableAt.After(f.clock.Now()) || st.LastError != "boom" {
		t.Errorf("the end isn't left for the next process: %+v", st)
	}
	jobstest.RunDue(t, f.j)
	w.want(t, 1)
	if attempts != 1 {
		t.Errorf("the tasks ran %d times", attempts)
	}
	jobstest.AssertFailed(t, f.j, kindTold.Name(), "1", "boom")
}
