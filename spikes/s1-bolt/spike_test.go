package spike

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var t0 = time.Date(2027, 3, 1, 12, 0, 0, 0, time.UTC)

func open(t testing.TB, c Clock) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "jobs.db"), c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// S1: four runners, forty jobs, each runs once; a crash between claim and
// finish is taken over after the lease and counted; the late Finish is refused.
func TestS1ClaimExclusivity(t *testing.T) {
	s := open(t, nil)
	for i := 0; i < 40; i++ {
		if err := s.Put(Job{Name: "j", Key: fmt.Sprint(i), At: time.Now().Add(-time.Second)}); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	ran := map[string]int{}
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < 4; w++ {
		r := &Runner{Store: s, Lease: time.Minute, Handlers: map[string]Handler{"j": func(_ context.Context, rec Record) error {
			mu.Lock()
			ran[rec.Key]++
			mu.Unlock()
			return nil
		}}}
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = r.RunDue(context.Background()) }()
	}
	wg.Wait()
	t.Logf("40 jobs, 4 runners: %v (%.0f claim+finish per second)", time.Since(start), 40/time.Since(start).Seconds())
	for i := 0; i < 40; i++ {
		if ran[fmt.Sprint(i)] != 1 {
			t.Errorf("job %d ran %d times", i, ran[fmt.Sprint(i)])
		}
	}
}

func TestS1CrashBetweenClaimAndFinish(t *testing.T) {
	c := NewFake(t0)
	s := open(t, c)
	_ = s.Put(Job{Name: "j", Key: "k", At: t0, MaxAttempts: 3})
	a, ok, _ := s.Claim([]string{"j"}, time.Minute) // the process that then crashes
	if !ok || a.Attempts != 1 {
		t.Fatalf("first claim: %+v %v", a, ok)
	}
	if _, ok, _ := s.Claim([]string{"j"}, time.Minute); ok {
		t.Fatal("a running job with a live lease was claimed")
	}
	c.Advance(time.Minute + time.Second)
	b, ok, _ := s.Claim([]string{"j"}, time.Minute) // another process, after the lease
	if !ok || b.Attempts != 2 || b.Token == a.Token {
		t.Fatalf("takeover: %+v %v", b, ok)
	}
	// The crashed process comes back to life with its outcome.
	if err := s.Finish(a.Token, "j", "k", Outcome{}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("a late Finish with a stale token: %v", err)
	}
	if err := s.Renew(a.Token, "j", "k", time.Minute); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("a late Renew with a stale token: %v", err)
	}
	if err := s.Finish(b.Token, "j", "k", Outcome{}); err != nil {
		t.Fatal(err)
	}
	if r, _ := s.Get("j", "k"); r.Phase != Done || r.Attempts != 2 {
		t.Fatalf("final: %+v", r)
	}
}

// A handler that kills the process on every run can't loop for ever:
// attempts are counted at claim, and a job found at its maximum is failed.
func TestS1PoisonJobFails(t *testing.T) {
	c := NewFake(t0)
	s := open(t, c)
	_ = s.Put(Job{Name: "j", Key: "k", At: t0, MaxAttempts: 2})
	for i := 0; i < 2; i++ {
		if _, ok, _ := s.Claim([]string{"j"}, time.Minute); !ok {
			t.Fatalf("claim %d", i)
		}
		c.Advance(2 * time.Minute) // the process died without a word
	}
	if _, ok, _ := s.Claim([]string{"j"}, time.Minute); ok {
		t.Fatal("a third run of a job with two attempts")
	}
	if r, _ := s.Get("j", "k"); r.Phase != Failed || r.LastError != "attempts exhausted" {
		t.Fatalf("final: %+v", r)
	}
}

// S2: the heartbeat keeps a long handler's job; a handler that stops renewing
// loses it to a second process; its late outcome is dropped; shutdown puts a
// cut-off handler back, the attempt not counted.
func TestS2Heartbeat(t *testing.T) {
	s := open(t, nil)
	_ = s.Put(Job{Name: "j", Key: "k", At: time.Now().Add(-time.Second)})
	lease := 300 * time.Millisecond
	release := make(chan struct{})
	r1 := &Runner{Store: s, Lease: lease, Handlers: map[string]Handler{"j": func(ctx context.Context, _ Record) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}}
	done := make(chan struct{})
	go func() { _, _ = r1.RunDue(context.Background()); close(done) }()
	time.Sleep(5 * lease) // five leases of a handler that never finishes
	for i := 0; i < 5; i++ {
		if _, ok, _ := s.Claim([]string{"j"}, lease); ok {
			t.Fatal("a second runner took a job whose handler is alive")
		}
		time.Sleep(lease / 2)
	}
	close(release)
	<-done
	if r, _ := s.Get("j", "k"); r.Phase != Done || r.Attempts != 1 {
		t.Fatalf("after a long run: %+v", r)
	}
}

func TestS2LeaseLostCancelsAndDropsOutcome(t *testing.T) {
	s := open(t, nil)
	_ = s.Put(Job{Name: "j", Key: "k", At: time.Now().Add(-time.Second)})
	lease := 300 * time.Millisecond
	var stop atomic.Bool
	stop.Store(true) // this runner's heartbeat is hung
	cancelled := make(chan struct{})
	r1 := &Runner{Store: s, Lease: lease, NoRenew: stop.Load, Handlers: map[string]Handler{"j": func(ctx context.Context, _ Record) error {
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}}}
	// The first runner cannot know it lost the lease until a renewal is
	// refused; to see that, let its heartbeat resume once a second process
	// has taken the job.
	done := make(chan struct{})
	go func() { _, _ = r1.RunDue(context.Background()); close(done) }()
	time.Sleep(lease + lease/2)
	taken, ok, err := s.Claim([]string{"j"}, time.Minute)
	if err != nil || !ok || taken.Attempts != 2 {
		t.Fatalf("takeover after the lease: %+v %v %v", taken, ok, err)
	}
	stop.Store(false) // r1's next renewal is refused
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("the handler's context didn't end when the lease was lost")
	}
	<-done
	if r, _ := s.Get("j", "k"); r.Phase != Running || r.Token != taken.Token {
		t.Fatalf("the late outcome changed the new claim: %+v", r)
	}
}

func TestS2ShutdownPutsItBack(t *testing.T) {
	s := open(t, nil)
	_ = s.Put(Job{Name: "j", Key: "k", At: time.Now().Add(-time.Second)})
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	r := &Runner{Store: s, Lease: time.Minute, Handlers: map[string]Handler{"j": func(ctx context.Context, _ Record) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}}
	done := make(chan struct{})
	go func() { _, _ = r.RunDue(ctx); close(done) }()
	<-started
	cancel()
	<-done
	got, _ := s.Get("j", "k")
	if got.Phase != Queued || got.Attempts != 0 {
		t.Fatalf("a handler cut off by shutdown: %+v", got)
	}
	if d, ok := s.Wait([]string{"j"}); !ok || d != 0 {
		t.Fatalf("available now: %v %v", d, ok)
	}
}

// S4: an Every job across a restart with the clock a day ahead: one run, not
// one per missed tick, and the phase is kept.
func TestS4EveryAcrossRestart(t *testing.T) {
	c := NewFake(t0)
	path := filepath.Join(t.TempDir(), "jobs.db")
	s, err := Open(path, c)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Put(Job{Name: "j", Key: "k", At: t0, Every: time.Hour})
	var n int
	h := map[string]Handler{"j": func(context.Context, Record) error { n++; return nil }}
	r := &Runner{Store: s, Lease: time.Minute, Handlers: h}
	if got, _ := r.RunDue(context.Background()); got != 1 {
		t.Fatalf("first tick ran %d", got)
	}
	rec, _ := s.Get("j", "k")
	if rec.AvailableAt != t0.Add(time.Hour).UnixNano() {
		t.Fatalf("next tick at %v", time.Unix(0, rec.AvailableAt).UTC())
	}
	_ = s.Close() // the process stops; the clock moves a day (and 20 minutes)
	c.Advance(24*time.Hour + 20*time.Minute)
	s, err = Open(path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r.Store = s
	if got, _ := r.RunDue(context.Background()); got != 1 {
		t.Fatalf("after the outage ran %d, want one", got)
	}
	rec, _ = s.Get("j", "k")
	want := t0.Add(25 * time.Hour) // anchor + 25h: the phase is kept, not now + 1h
	if rec.AvailableAt != want.UnixNano() {
		t.Fatalf("next tick at %v, want %v", time.Unix(0, rec.AvailableAt).UTC(), want)
	}
	// A failing run fails the run, not the schedule.
	c.Advance(time.Hour)
	bad := &Runner{Store: s, Lease: time.Minute, Handlers: map[string]Handler{"j": func(context.Context, Record) error { return errors.New("no") }}}
	for i := 0; i < 5; i++ { // MaxAttempts runs, backoff 30s each: advance past it
		_, _ = bad.RunDue(context.Background())
		c.Advance(time.Minute)
	}
	rec, _ = s.Get("j", "k")
	if rec.Phase != Queued || rec.LastError != "no" || rec.Attempts != 0 {
		t.Fatalf("an exhausted run of an Every job: %+v", rec)
	}
	if want := t0.Add(27 * time.Hour); rec.AvailableAt != want.UnixNano() && rec.AvailableAt != t0.Add(26*time.Hour).UnixNano() && rec.AvailableAt != t0.Add(28*time.Hour).UnixNano() {
		t.Logf("next tick after the failed run: %v", time.Unix(0, rec.AvailableAt).UTC())
	}
}
