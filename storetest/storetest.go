// Package storetest is the conformance suite every jobs.Store runs
// (interface §5.3): jobstest's in-memory store, jobs/pgx, and any other.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

// Start is the time every case's clock starts at.
var Start = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

// Tolerance is how far a store's time may drift from the test clock's: a
// database store follows the clock through a skew, and its own clock moves
// meanwhile.
const Tolerance = 2 * time.Second

// Run runs the suite against stores made by new, each with the clock it is
// given. A store whose Scope.Transactional() is true also runs the
// transactional cases.
func Run(t *testing.T, new func(t *testing.T, c *jobstest.Clock) jobs.Store) {
	cases := []struct {
		name string
		f    func(*testing.T, *env)
	}{
		{"ScheduleMoveWithdraw", testScheduleMoveWithdraw},
		{"PutRunningRefused", testPutRunning},
		{"ClaimExclusivity", testExclusivity},
		{"ClaimOnlyHandledAndDue", testClaimFilter},
		{"LeaseTakeover", testTakeover},
		{"AttemptsCountedAtClaim", testPoison},
		{"RetryWaits", testRetry},
		{"ShutdownRequeueUncounted", testRequeue},
		{"OutcomeAfterCancelledContext", testCancelledContext},
		{"EveryAcrossOutage", testEveryOutage},
		{"EveryFailedRunKeepsSchedule", testEveryFailed},
		{"Expired", testExpired},
		{"CancelQueuedAndRunning", testCancel},
		{"CancelSurvivesTakeover", testCancelTakeover},
		{"Wait", testWait},
		{"PagingAndPrune", testPaging},
		{"HeldOutcome", testHeld},
		{"DiscardKeepsTheClaim", testDiscard},
		{"FailedCommitAfterCancel", testFailedCommitCancelled},
		{"TxCommitTogether", testTxCommit},
		{"TxFailedTaskRollsBack", testTxRollback},
		{"TxStaleTokenRollsBack", testTxStale},
		{"TxWhenFailedTogether", testTxWhenFailed},
		{"TxWhenFailedCancelled", testTxWhenFailedCancelled},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clock := jobstest.NewClock(Start)
			s := new(t, clock)
			c.f(t, &env{t: t, clock: clock, s: s, ctx: context.Background()})
		})
	}
}

type env struct {
	t     *testing.T
	clock *jobstest.Clock
	s     jobs.Store
	ctx   context.Context
}

// cfg is a Config with a short lease and fixed values.
type cfg struct{ attempts int }

func (cfg) JobsConcurrency() int               { return 1 }
func (cfg) JobsLease() time.Duration           { return time.Minute }
func (c cfg) JobsMaxAttempts() int             { return c.attempts }
func (cfg) JobsRetryMaxBackoff() time.Duration { return time.Hour }
func (cfg) JobsPoll() time.Duration            { return time.Second }
func (cfg) JobsShutdownTimeout() time.Duration { return 5 * time.Second }
func (cfg) JobsRetention() time.Duration       { return 24 * time.Hour }
func (cfg) JobsScheduleEvery() jobs.Timing     { return jobs.Anchored }

func (e *env) jobs(opts ...jobs.Option) *jobs.Jobs {
	e.t.Helper()
	j, err := jobs.New(e.s, cfg{attempts: 3}, append([]jobs.Option{jobs.WithClock(e.clock)}, opts...)...)
	if err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *env) put(j jobs.Job) jobs.State {
	e.t.Helper()
	if j.Schedule.Kind() == jobs.KindEvery && j.Schedule.Timing() == 0 {
		j.Schedule = jobs.Every(j.Schedule.Interval(), jobs.Timed(jobs.Anchored), jobs.Starting(j.Schedule.At()))
	}
	st, err := e.s.Put(e.ctx, j)
	if err != nil {
		e.t.Fatalf("Put %s/%s: %v", j.Name, j.Key, err)
	}
	return st
}

func (e *env) get(name, key string) jobs.State {
	e.t.Helper()
	st, err := e.s.Get(e.ctx, name, key)
	if err != nil {
		e.t.Fatalf("Get %s/%s: %v", name, key, err)
	}
	return st
}

func (e *env) claim(names ...string) (jobs.Claim, bool) {
	e.t.Helper()
	c, ok, err := e.s.Claim(e.ctx, names, time.Minute)
	if err != nil {
		e.t.Fatalf("Claim: %v", err)
	}
	return c, ok
}

func near(a, b time.Time) bool {
	d := a.Sub(b)
	return d < Tolerance && d > -Tolerance
}

func (e *env) wantNear(what string, got, want time.Time) {
	e.t.Helper()
	if !near(got, want) {
		e.t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func now(e *env) time.Time { return e.clock.Now() }

func testScheduleMoveWithdraw(t *testing.T, e *env) {
	at := now(e).Add(time.Hour)
	st := e.put(jobs.Job{Name: "mail", Key: "1", Schedule: jobs.At(at), Payload: []byte("x"), MaxAttempts: 2})
	if st.Phase != jobs.Queued || !st.ScheduledAt.Equal(at) || st.RunID == "" || st.Attempts != 0 {
		t.Fatalf("Put: %+v", st)
	}
	got := e.get("mail", "1")
	if got.RunID != st.RunID || !got.AvailableAt.Equal(at) || got.Schedule.Kind() != jobs.KindAt || !got.Schedule.At().Equal(at) {
		t.Errorf("Get: %+v", got)
	}
	at2 := now(e).Add(2 * time.Hour)
	moved := e.put(jobs.Job{Name: "mail", Key: "1", Schedule: jobs.At(at2)})
	if moved.RunID == st.RunID || !moved.ScheduledAt.Equal(at2) {
		t.Errorf("a moved job keeps its run id or time: %+v", moved)
	}
	if res, err := e.s.RequestCancel(e.ctx, "mail", "1"); err != nil || res != jobs.CancelledQueued {
		t.Fatalf("RequestCancel: %v, %v", res, err)
	}
	if p := e.get("mail", "1").Phase; p != jobs.Cancelled {
		t.Errorf("withdrawn job is %s", p)
	}
	if _, ok := e.claim("mail"); ok {
		t.Error("a cancelled job was claimed")
	}
	if err := e.s.Delete(e.ctx, "mail", "1"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.s.Get(e.ctx, "mail", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("Get after Delete: %v", err)
	}
	if err := e.s.Delete(e.ctx, "mail", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("Delete twice: %v", err)
	}
	if _, err := e.s.RequestCancel(e.ctx, "mail", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("RequestCancel of nothing: %v", err)
	}
	// An Every schedule with no start begins at the store's now (A3).
	ev := e.put(jobs.Job{Name: "tick", Key: "1", Schedule: jobs.Every(time.Hour, jobs.Timed(jobs.AfterStart))})
	e.wantNear("Every's anchor", ev.Schedule.At(), now(e))
	if ev.Schedule.Timing() != jobs.AfterStart || ev.Schedule.Interval() != time.Hour {
		t.Errorf("Every stored as %v %v", ev.Schedule.Timing(), ev.Schedule.Interval())
	}
}

func testPutRunning(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	if _, ok := e.claim("a"); !ok {
		t.Fatal("not claimed")
	}
	if _, err := e.s.Put(e.ctx, jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))}); !errors.Is(err, jobs.ErrRunning) {
		t.Errorf("Put of a running job: %v", err)
	}
	if err := e.s.Delete(e.ctx, "a", "1"); !errors.Is(err, jobs.ErrRunning) {
		t.Errorf("Delete of a running job: %v", err)
	}
}

func testExclusivity(t *testing.T, e *env) {
	for i := range 40 {
		e.put(jobs.Job{Name: "x", Key: fmt.Sprint(i), Schedule: jobs.At(now(e).Add(-time.Minute))})
	}
	var mu sync.Mutex
	ran := map[string]int{}
	var wg sync.WaitGroup
	for range 4 {
		j := e.jobs()
		j.Handle("x", func(_ context.Context, r jobs.Run) error {
			mu.Lock()
			ran[r.Key]++
			mu.Unlock()
			return nil
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := j.RunDue(e.ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for i := range 40 {
		if n := ran[fmt.Sprint(i)]; n != 1 {
			t.Errorf("job %d ran %d times", i, n)
		}
		if p := e.get("x", fmt.Sprint(i)).Phase; p != jobs.Done {
			t.Errorf("job %d is %s", i, p)
		}
	}
}

func testClaimFilter(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "later", Key: "1", Schedule: jobs.At(now(e).Add(time.Minute))})
	e.put(jobs.Job{Name: "other", Key: "1", Schedule: jobs.At(now(e))})
	if c, ok := e.claim("later"); ok {
		t.Errorf("claimed a job not due: %+v", c)
	}
	if c, ok := e.claim("nobody"); ok {
		t.Errorf("claimed a name not asked for: %+v", c)
	}
	e.put(jobs.Job{Name: "a", Key: "2", Schedule: jobs.At(now(e).Add(-time.Minute))})
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e).Add(-2 * time.Minute)), Payload: []byte("p"), Timeout: time.Second})
	c, ok := e.claim("a", "later")
	if !ok || c.Run.Key != "1" {
		t.Fatalf("want the earliest, a/1: %+v %v", c, ok)
	}
	r := c.Run
	if r.Attempt != 1 || r.ID == "" || r.IdempotencyKey != "a/1/"+r.ID || string(r.Payload) != "p" ||
		c.Token == "" || c.Timeout != time.Second || r.Timeout != time.Second {
		t.Errorf("claim: %+v", c)
	}
	e.wantNear("LeaseEnd", c.LeaseEnd, now(e).Add(time.Minute))
	e.wantNear("ScheduledAt", r.ScheduledAt, now(e).Add(-2*time.Minute))
	if p := e.get("a", "1"); p.Phase != jobs.Running || p.Attempts != 1 {
		t.Errorf("claimed job: %+v", p)
	}
}

func testTakeover(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	c1, _ := e.claim("a")
	if err := e.s.Renew(e.ctx, c1.Token, time.Minute); err != nil {
		t.Fatalf("Renew: %v", err)
	}
	if _, ok := e.claim("a"); ok {
		t.Fatal("a leased job was claimed")
	}
	sc1, err := e.s.Begin(e.ctx, c1)
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(2 * time.Minute)
	c2, ok := e.claim("a")
	if !ok {
		t.Fatal("an expired lease was not taken over")
	}
	if c2.Run.ID != c1.Run.ID || c2.Run.Attempt != 2 || c2.Token == c1.Token || c2.Run.IdempotencyKey != c1.Run.IdempotencyKey {
		t.Errorf("takeover: %+v after %+v", c2, c1)
	}
	if err := e.s.Renew(e.ctx, c1.Token, time.Minute); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Errorf("Renew with a stale token: %v", err)
	}
	if err := e.s.Finish(e.ctx, c1.Token, jobs.Outcome{Kind: jobs.OutcomeDone}); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Errorf("Finish with a stale token: %v", err)
	}
	if err := sc1.Commit(e.ctx, jobs.Outcome{Kind: jobs.OutcomeDone}); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Errorf("Commit with a stale token: %v", err)
	}
	if p := e.get("a", "1").Phase; p != jobs.Running {
		t.Errorf("a stale outcome changed the job: %s", p)
	}
	if err := e.s.Finish(e.ctx, c2.Token, jobs.Outcome{Kind: jobs.OutcomeDone}); err != nil {
		t.Errorf("Finish: %v", err)
	}
	st := e.get("a", "1")
	if st.Phase != jobs.Done || st.Finished.IsZero() || st.LastError != "" {
		t.Errorf("done: %+v", st)
	}
	if err := e.s.Finish(e.ctx, c2.Token, jobs.Outcome{Kind: jobs.OutcomeDone}); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Errorf("Finish twice: %v", err)
	}
}

func testPoison(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "p", Key: "1", Schedule: jobs.At(now(e)), MaxAttempts: 2})
	for i := 1; i <= 2; i++ { // two attempts that kill their process
		c, ok := e.claim("p")
		if !ok || c.Run.Attempt != i {
			t.Fatalf("claim %d: %+v %v", i, c, ok)
		}
		e.clock.Advance(2 * time.Minute)
	}
	j := e.jobs()
	var ran atomic.Int32
	j.Handle("p", func(context.Context, jobs.Run) error { ran.Add(1); return nil })
	if n, err := j.RunDue(e.ctx); err != nil || n != 0 {
		t.Errorf("RunDue: %d, %v", n, err)
	}
	if ran.Load() != 0 {
		t.Error("a job past its attempts ran")
	}
	st := e.get("p", "1")
	if st.Phase != jobs.Failed || st.LastError == "" {
		t.Errorf("poison job: %+v", st)
	}
}

func testRetry(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "r", Key: "1", Schedule: jobs.At(now(e))})
	c, _ := e.claim("r")
	if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeRetry, Err: "boom", Reason: jobs.ReasonTransient, After: time.Minute}); err != nil {
		t.Fatal(err)
	}
	st := e.get("r", "1")
	if st.Phase != jobs.Queued || st.LastError != "boom" || st.Attempts != 1 || st.RunID != c.Run.ID {
		t.Errorf("retry: %+v", st)
	}
	e.wantNear("AvailableAt", st.AvailableAt, now(e).Add(time.Minute))
	if _, ok := e.claim("r"); ok {
		t.Error("claimed before the retry's wait")
	}
	e.clock.Advance(61 * time.Second)
	c2, ok := e.claim("r")
	if !ok || c2.Run.Attempt != 2 || c2.Run.ID != c.Run.ID {
		t.Fatalf("second attempt: %+v %v", c2, ok)
	}
	if err := e.s.Finish(e.ctx, c2.Token, jobs.Outcome{Kind: jobs.OutcomeFailed, Err: "for good", Reason: jobs.ReasonPermanent}); err != nil {
		t.Fatal(err)
	}
	if st := e.get("r", "1"); st.Phase != jobs.Failed || st.LastError != "for good" || st.Finished.IsZero() {
		t.Errorf("failed: %+v", st)
	}
}

func testRequeue(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "s", Key: "1", Schedule: jobs.At(now(e).Add(-time.Hour))})
	c, _ := e.claim("s")
	if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeRequeue, Reason: jobs.ReasonShutdown}); err != nil {
		t.Fatal(err)
	}
	st := e.get("s", "1")
	if st.Phase != jobs.Queued || st.Attempts != 0 || st.RunID != c.Run.ID {
		t.Errorf("requeued: %+v", st)
	}
	e.wantNear("AvailableAt", st.AvailableAt, now(e))
	c2, ok := e.claim("s")
	if !ok || c2.Run.Attempt != 1 {
		t.Errorf("after a requeue: %+v %v", c2, ok)
	}
}

func testCancelledContext(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "c", Key: "1", Schedule: jobs.At(now(e))})
	j := e.jobs()
	ctx, cancel := context.WithCancel(e.ctx)
	j.Handle("c", func(ctx context.Context, _ jobs.Run) error { cancel(); <-ctx.Done(); return ctx.Err() })
	_, _ = j.RunDue(ctx)
	st := e.get("c", "1")
	if st.Phase != jobs.Queued || st.Attempts != 0 {
		t.Errorf("a run cut off by its context: %+v", st)
	}
}

func testEveryOutage(t *testing.T, e *env) {
	t0 := now(e)
	j := e.jobs()
	var runs atomic.Int32
	j.Handle("tick", func(_ context.Context, r jobs.Run) error { runs.Add(1); return nil })
	if err := j.Schedule(e.ctx, jobs.Job{Name: "tick", Key: "1", Schedule: jobs.Every(time.Hour, jobs.Starting(t0))}); err != nil {
		t.Fatal(err)
	}
	if n := jobstest.RunDue(t, j); n != 1 {
		t.Errorf("first run: %d", n)
	}
	first := e.get("tick", "1")
	if first.Phase != jobs.Queued || !first.ScheduledAt.Equal(t0.Add(time.Hour)) || first.Attempts != 0 {
		t.Errorf("after the first run: %+v", first)
	}
	e.clock.Advance(5*time.Hour + 30*time.Minute) // an outage
	if n := jobstest.RunDue(t, j); n != 1 {
		t.Errorf("after an outage, %d runs; want one", n)
	}
	st := e.get("tick", "1")
	if !st.ScheduledAt.Equal(t0.Add(6 * time.Hour)) {
		t.Errorf("the anchor grid moved: next %v, want %v", st.ScheduledAt, t0.Add(6*time.Hour))
	}
	if st.RunID == first.RunID {
		t.Error("an Every job's next run kept the run id")
	}
	if runs.Load() != 2 {
		t.Errorf("%d runs", runs.Load())
	}
}

func testEveryFailed(t *testing.T, e *env) {
	t0 := now(e)
	j := e.jobs()
	j.Handle("tick", func(context.Context, jobs.Run) error { return jobs.Permanent(errors.New("nope")) })
	if err := j.Schedule(e.ctx, jobs.Job{Name: "tick", Key: "1", Schedule: jobs.Every(time.Hour, jobs.Starting(t0))}); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	st := e.get("tick", "1")
	if st.Phase != jobs.Queued || !st.ScheduledAt.Equal(t0.Add(time.Hour)) || st.LastError != "nope" {
		t.Errorf("an Every job's failed run: %+v", st)
	}
	jobstest.AssertFailed(t, j, "tick", "1", "nope")
}

func testExpired(t *testing.T, e *env) {
	j := e.jobs()
	var ran atomic.Bool
	j.Handle("late", func(context.Context, jobs.Run) error { ran.Store(true); return nil })
	if err := j.Schedule(e.ctx, jobs.Job{Name: "late", Key: "1", Schedule: jobs.At(now(e)), NotAfter: now(e).Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(2 * time.Minute)
	if n := jobstest.RunDue(t, j); n != 0 || ran.Load() {
		t.Errorf("an expired job ran (%d)", n)
	}
	if st := e.get("late", "1"); st.Phase != jobs.Expired || st.Finished.IsZero() {
		t.Errorf("expired: %+v", st)
	}
}

func testCancel(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	c, _ := e.claim("a")
	res, err := e.s.RequestCancel(e.ctx, "a", "1")
	if err != nil || res != jobs.CancelRequested {
		t.Fatalf("RequestCancel of a running job: %v %v", res, err)
	}
	if err := e.s.Renew(e.ctx, c.Token, time.Minute); !errors.Is(err, jobs.ErrCancelRequested) {
		t.Errorf("Renew after a cancel request: %v", err)
	}
	if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeRetry, Err: "x", After: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if st := e.get("a", "1"); st.Phase != jobs.Cancelled || st.Finished.IsZero() {
		t.Errorf("a cancelled run: %+v", st)
	}

	// Through Jobs: a running Every job cancelled from its own task isn't queued again.
	j := e.jobs()
	j.Handle("tick", func(ctx context.Context, r jobs.Run) error {
		if err := j.Cancel(ctx, r.Name, r.Key); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if err := j.Schedule(e.ctx, jobs.Job{Name: "tick", Key: "1", Schedule: jobs.Every(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	jobstest.AssertPhase(t, j, "tick", "1", jobs.Cancelled)
}

// A cancel requested while one claim held the job reaches the next claim,
// and only that one (amendment A6).
func testCancelTakeover(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	c1, _ := e.claim("a")
	if c1.CancelRequested {
		t.Fatal("a fresh claim says a cancel was requested")
	}
	if _, err := e.s.RequestCancel(e.ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(2 * time.Minute)
	c2, ok := e.claim("a")
	if !ok || !c2.CancelRequested {
		t.Fatalf("takeover after a cancel: %+v, %v", c2, ok)
	}
	if err := e.s.Finish(e.ctx, c2.Token, jobs.Outcome{Kind: jobs.OutcomeCancelled}); err != nil {
		t.Fatal(err)
	}
	if p := e.get("a", "1").Phase; p != jobs.Cancelled {
		t.Errorf("phase %s", p)
	}
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	if c3, ok := e.claim("a"); !ok || c3.CancelRequested {
		t.Errorf("a moved job kept the cancel: %+v, %v", c3, ok)
	}
}

func testWait(t *testing.T, e *env) {
	if _, ok, err := e.s.Wait(e.ctx, []string{"w"}); err != nil || ok {
		t.Errorf("Wait with nothing: %v %v", ok, err)
	}
	e.put(jobs.Job{Name: "w", Key: "1", Schedule: jobs.At(now(e).Add(10 * time.Minute))})
	e.put(jobs.Job{Name: "other", Key: "1", Schedule: jobs.At(now(e))})
	d, ok, err := e.s.Wait(e.ctx, []string{"w"})
	if err != nil || !ok || d < 10*time.Minute-Tolerance || d > 10*time.Minute+Tolerance {
		t.Errorf("Wait: %v %v %v", d, ok, err)
	}
	e.clock.Advance(time.Hour)
	if d, ok, _ := e.s.Wait(e.ctx, []string{"w"}); !ok || d != 0 {
		t.Errorf("Wait for a due job: %v %v", d, ok)
	}
}

func testPaging(t *testing.T, e *env) {
	for i := range 7 {
		e.put(jobs.Job{Name: "p", Key: fmt.Sprint(i), Schedule: jobs.At(now(e).Add(time.Hour))})
	}
	e.put(jobs.Job{Name: "q", Key: "0", Schedule: jobs.At(now(e))})
	var keys []string
	cursor := ""
	for pages := 0; ; pages++ {
		page, next, err := e.s.List(e.ctx, jobs.Filter{Name: "p", Limit: 3, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) > 3 || pages > 3 {
			t.Fatalf("page %d: %d jobs", pages, len(page))
		}
		for _, st := range page {
			keys = append(keys, st.Key)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if fmt.Sprint(keys) != "[0 1 2 3 4 5 6]" {
		t.Errorf("paged keys %v", keys)
	}
	all, _, err := e.s.List(e.ctx, jobs.Filter{})
	if err != nil || len(all) != 8 || all[7].Name != "q" {
		t.Errorf("List all: %d, %v", len(all), err)
	}
	j := e.jobs()
	j.Handle("q", func(context.Context, jobs.Run) error { return nil })
	jobstest.RunDue(t, j)
	done, _, _ := e.s.List(e.ctx, jobs.Filter{Phases: []jobs.Phase{jobs.Done, jobs.Failed}})
	if len(done) != 1 || done[0].Name != "q" {
		t.Errorf("List done: %+v", done)
	}
	if n, err := e.s.Prune(e.ctx, now(e).Add(-time.Hour)); err != nil || n != 0 {
		t.Errorf("Prune too early: %d %v", n, err)
	}
	e.clock.Advance(2 * time.Hour)
	if n, err := e.s.Prune(e.ctx, now(e).Add(-time.Hour)); err != nil || n != 1 {
		t.Errorf("Prune: %d %v", n, err)
	}
	if _, err := e.s.Get(e.ctx, "q", "0"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("a pruned job: %v", err)
	}
}

// transactional skips the test unless the store's scopes are transactions.
func transactional(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "probe", Key: "1", Schedule: jobs.At(now(e))})
	c, _ := e.claim("probe")
	sc, err := e.s.Begin(e.ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	tx := sc.Transactional()
	if err := sc.Rollback(e.ctx, jobs.Outcome{Kind: jobs.OutcomeCancelled}); err != nil {
		t.Fatal(err)
	}
	if !tx {
		t.Skip("the store's scopes are not transactions")
	}
}

func side(ctx context.Context, j *jobs.Jobs, key string) error {
	return j.Schedule(ctx, jobs.Job{Name: "side", Key: key, Schedule: jobs.At(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))})
}

func testTxCommit(t *testing.T, e *env) {
	transactional(t, e)
	j := e.jobs()
	j.Handle("a", func(ctx context.Context, r jobs.Run) error { return side(ctx, j, "1") },
		func(ctx context.Context, r jobs.Run) error { return side(ctx, j, "2") })
	if err := j.Schedule(e.ctx, jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))}); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	jobstest.AssertRan(t, j, "a", "1")
	e.get("side", "1")
	e.get("side", "2")
}

func testTxRollback(t *testing.T, e *env) {
	transactional(t, e)
	j := e.jobs()
	j.Handle("a", func(ctx context.Context, r jobs.Run) error { return side(ctx, j, "1") },
		func(ctx context.Context, r jobs.Run) error { return jobs.Permanent(errors.New("second task failed")) })
	if err := j.Schedule(e.ctx, jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))}); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	jobstest.AssertFailed(t, j, "a", "1", "second task failed")
	if _, err := e.s.Get(e.ctx, "side", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("a failed run's write was kept: %v", err)
	}
}

func testTxStale(t *testing.T, e *env) {
	transactional(t, e)
	j := e.jobs()
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	c1, _ := e.claim("a")
	sc, err := e.s.Begin(e.ctx, c1)
	if err != nil {
		t.Fatal(err)
	}
	if err := side(sc.Context(e.ctx), j, "1"); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(2 * time.Minute)
	c2, ok := e.claim("a")
	if !ok {
		t.Fatal("no takeover")
	}
	if err := sc.Commit(e.ctx, jobs.Outcome{Kind: jobs.OutcomeDone}); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Errorf("Commit with a stale token: %v", err)
	}
	if _, err := e.s.Get(e.ctx, "side", "1"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("a stale run's write was kept: %v", err)
	}
	if err := e.s.Finish(e.ctx, c2.Token, jobs.Outcome{Kind: jobs.OutcomeDone}); err != nil {
		t.Error(err)
	}
}

// A held outcome keeps the run for its end alone: the next claim says how it
// ended, adds no attempt, and leaves the job's own settings as they were
// (amendment A9).
func testHeld(t *testing.T, e *env) {
	for _, kind := range []jobs.OutcomeKind{jobs.OutcomeFailed, jobs.OutcomeExpired} {
		name := fmt.Sprintf("held%d", kind)
		start := now(e)
		put := e.put(jobs.Job{Name: name, Key: "1", MaxAttempts: 2, Schedule: jobs.Every(24*time.Hour, jobs.Timed(jobs.Anchored), jobs.Starting(start))})
		c, _ := e.claim(name)
		if c.Ended != 0 || c.LastError != "" {
			t.Errorf("a fresh claim is over: %+v", c)
		}
		attempts, text := 1, "boom"
		if kind == jobs.OutcomeExpired {
			attempts, text = 0, ""
		}
		for range 2 {
			if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: kind, Err: text, Held: true, After: time.Hour}); err != nil {
				t.Fatal(err)
			}
			st := e.get(name, "1")
			if st.Phase != jobs.Queued || st.Attempts != attempts || st.LastError != text || st.RunID != put.RunID || !st.Finished.IsZero() {
				t.Errorf("held: %+v", st)
			}
			e.wantNear("AvailableAt", st.AvailableAt, now(e).Add(time.Hour))
			if _, ok := e.claim(name); ok {
				t.Error("claimed before the held outcome's wait")
			}
			e.clock.Advance(time.Hour + time.Minute)
			var ok bool
			if c, ok = e.claim(name); !ok || c.Ended != kind || c.LastError != text || c.Run.Attempt != attempts || c.Run.MaxAttempts != 2 || c.Run.ID != put.RunID {
				t.Fatalf("the claim of a held run: %+v, %v", c, ok)
			}
			// The holder dies, and the next claim still knows.
			e.clock.Advance(2 * time.Minute)
			if c, ok = e.claim(name); !ok || c.Ended != kind || c.Run.Attempt != attempts {
				t.Fatalf("the takeover of a held run: %+v, %v", c, ok)
			}
		}
		if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeFailed, Err: "boom", Next: start.Add(24 * time.Hour)}); err != nil {
			t.Fatal(err)
		}
		e.clock.Advance(start.Add(25 * time.Hour).Sub(now(e)))
		if c, ok := e.claim(name); !ok || c.Ended != 0 || c.Run.Attempt != 1 || c.Run.MaxAttempts != 2 || c.Run.ID == put.RunID {
			t.Errorf("the run after a held one: %+v, %v", c, ok)
		}
	}
	// Moving a held job starts it anew.
	e.put(jobs.Job{Name: "m", Key: "1", Schedule: jobs.At(now(e)), MaxAttempts: 3})
	c, _ := e.claim("m")
	if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: jobs.OutcomeFailed, Err: "boom", Held: true}); err != nil {
		t.Fatal(err)
	}
	e.put(jobs.Job{Name: "m", Key: "1", Schedule: jobs.At(now(e))})
	if c, ok := e.claim("m"); !ok || c.Ended != 0 || c.Run.Attempt != 1 || c.Run.MaxAttempts != 0 {
		t.Errorf("a moved job is still over: %+v, %v", c, ok)
	}
}

// Rollback with a zero Outcome ends the scope and not the claim (A9).
func testDiscard(t *testing.T, e *env) {
	e.put(jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(now(e))})
	c, _ := e.claim("a")
	sc, err := e.s.Begin(e.ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Rollback(e.ctx, jobs.Outcome{}); err != nil {
		t.Fatalf("Rollback with a zero Outcome: %v", err)
	}
	if st := e.get("a", "1"); st.Phase != jobs.Running || st.Attempts != 1 {
		t.Errorf("after a discard: %+v", st)
	}
	if err := e.s.Renew(e.ctx, c.Token, time.Minute); err != nil {
		t.Errorf("Renew after a discard: %v", err)
	}
	if sc, err = e.s.Begin(e.ctx, c); err != nil {
		t.Fatal(err)
	}
	if err := sc.Commit(e.ctx, jobs.Outcome{Kind: jobs.OutcomeFailed, Err: "boom"}); err != nil {
		t.Fatal(err)
	}
	if st := e.get("a", "1"); st.Phase != jobs.Failed || st.LastError != "boom" || st.Finished.IsZero() {
		t.Errorf("a committed failure: %+v", st)
	}
}

// A run cancelled meanwhile isn't committed as Failed or Expired (A9).
func testFailedCommitCancelled(t *testing.T, e *env) {
	for _, kind := range []jobs.OutcomeKind{jobs.OutcomeFailed, jobs.OutcomeExpired} {
		name := fmt.Sprintf("c%d", kind)
		e.put(jobs.Job{Name: name, Key: "1", Schedule: jobs.At(now(e))})
		c, _ := e.claim(name)
		sc, err := e.s.Begin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.s.RequestCancel(e.ctx, name, "1"); err != nil {
			t.Fatal(err)
		}
		if err := sc.Commit(e.ctx, jobs.Outcome{Kind: kind, Err: "boom"}); !errors.Is(err, jobs.ErrCancelRequested) {
			t.Errorf("Commit of a cancelled run: %v", err)
		}
		if err := e.s.Finish(e.ctx, c.Token, jobs.Outcome{Kind: kind, Err: "boom", Held: true}); err != nil {
			t.Fatal(err)
		}
		if p := e.get(name, "1").Phase; p != jobs.Cancelled {
			t.Errorf("a cancelled run held for its end is %s", p)
		}
	}
}

var kindSide = jobs.Declare("storetest.when_failed")

// What a WhenFailed func writes and the run's end are one commit, and what the
// attempt wrote is not in it (A9).
func testTxWhenFailed(t *testing.T, e *env) {
	transactional(t, e)
	j := e.jobs()
	j.HandleKind(kindSide, func(ctx context.Context, r jobs.Run) error {
		if err := side(ctx, j, "attempt"); err != nil {
			return err
		}
		return jobs.Permanent(errors.New("boom"))
	})
	calls := 0
	j.WhenFailed(kindSide, func(ctx context.Context, r jobs.Run, s jobs.State) error {
		calls++
		if err := side(ctx, j, "told"); err != nil {
			return err
		}
		if _, err := e.s.Get(e.ctx, "side", "told"); !errors.Is(err, jobs.ErrNotFound) {
			t.Errorf("the func's write is seen before its commit: %v", err)
		}
		if calls == 1 {
			return errors.New("not now")
		}
		return nil
	})
	if err := j.Schedule(e.ctx, kindSide.Job("1", jobs.At(now(e)))); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	if _, err := e.s.Get(e.ctx, "side", "told"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("a write of a func that failed was kept: %v", err)
	}
	jobstest.AssertPhase(t, j, kindSide.Name(), "1", jobs.Queued)
	e.clock.Advance(2 * time.Hour)
	jobstest.RunDue(t, j)
	jobstest.AssertFailed(t, j, kindSide.Name(), "1", "boom")
	e.get("side", "told")
	if _, err := e.s.Get(e.ctx, "side", "attempt"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("the failed attempt's write was kept: %v", err)
	}
	if calls != 2 {
		t.Errorf("%d calls", calls)
	}
}

// What a WhenFailed func wrote isn't kept when the job was cancelled meanwhile (A9).
func testTxWhenFailedCancelled(t *testing.T, e *env) {
	transactional(t, e)
	j := e.jobs()
	j.HandleKind(kindSide, func(context.Context, jobs.Run) error { return errors.New("boom") })
	calls := 0
	j.WhenFailed(kindSide, func(ctx context.Context, r jobs.Run, s jobs.State) error {
		calls++
		if err := side(ctx, j, "told"); err != nil {
			return err
		}
		_, err := e.s.RequestCancel(e.ctx, r.Name, r.Key) // another connection's
		return err
	})
	job := kindSide.Job("1", jobs.At(now(e)))
	job.MaxAttempts = 1
	if err := j.Schedule(e.ctx, job); err != nil {
		t.Fatal(err)
	}
	jobstest.RunDue(t, j)
	jobstest.AssertPhase(t, j, kindSide.Name(), "1", jobs.Cancelled)
	if _, err := e.s.Get(e.ctx, "side", "told"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("a write that goes with a cancelled job was kept: %v", err)
	}
	if calls != 1 {
		t.Errorf("%d calls", calls)
	}
}
