package jobstest_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

// A cancel that lands as a scope commits Failed is either refused or too late: Commit
// never says that a run failed which was cancelled.
func TestCommitAgainstCancel(t *testing.T) {
	ctx, t0 := context.Background(), time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)
	for range 20000 {
		s := jobstest.NewStore(jobstest.NewClock(t0))
		if _, err := s.Put(ctx, jobs.Job{Name: "a", Key: "1", Schedule: jobs.At(t0)}); err != nil {
			t.Fatal(err)
		}
		c, _, err := s.Claim(ctx, []string{"a"}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		sc, err := s.Begin(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 { // others at the store's lock, so that the cancel can come in between
			wg.Go(func() { <-start; _, _, _ = s.Wait(ctx, nil); _, _ = s.RequestCancel(ctx, "a", "1") })
		}
		var got error
		wg.Go(func() { <-start; got = sc.Commit(ctx, jobs.Outcome{Kind: jobs.OutcomeFailed, Err: "boom"}) })
		close(start)
		wg.Wait()
		st, err := s.Get(ctx, "a", "1")
		if err != nil {
			t.Fatal(err)
		}
		if got == nil && st.Phase != jobs.Failed || got != nil && !errors.Is(got, jobs.ErrCancelRequested) {
			t.Fatalf("Commit said %v, and the job is %s", got, st.Phase)
		}
	}
}
