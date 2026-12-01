package spike

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func setup(t *testing.T) (*Store, context.Context) {
	dsn := os.Getenv("JOBS_S5_DSN")
	if dsn == "" {
		t.Skip("set JOBS_S5_DSN to a PostgreSQL URL")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS job, jobs_clock CASCADE; "+string(schema)); err != nil {
		t.Fatal(err)
	}
	return &Store{Pool: pool}, ctx
}

func TestS5Exclusivity(t *testing.T) {
	s, ctx := setup(t)
	for i := 0; i < 40; i++ {
		if _, err := s.Put(ctx, "j", fmt.Sprint(i), time.Now().Add(-time.Minute), 0, 5); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	ran := map[string]int{}
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, ok, err := s.Claim(ctx, []string{"j"}, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				mu.Lock()
				ran[c.Key]++
				mu.Unlock()
				if err := s.Done(ctx, c.Token, c.Name, c.Key); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("40 jobs, 4 runners: %v (%.0f claim+done per second)", time.Since(start), 40/time.Since(start).Seconds())
	for i := 0; i < 40; i++ {
		if ran[fmt.Sprint(i)] != 1 {
			t.Errorf("job %d ran %d times", i, ran[fmt.Sprint(i)])
		}
	}
}

func TestS5LeaseTakeoverStaleTokenPoison(t *testing.T) {
	s, ctx := setup(t)
	if _, err := s.Put(ctx, "j", "k", time.Now().Add(-time.Second), 0, 2); err != nil {
		t.Fatal(err)
	}
	a, ok, _ := s.Claim(ctx, []string{"j"}, time.Minute)
	if !ok || a.Attempts != 1 {
		t.Fatalf("claim: %+v %v", a, ok)
	}
	if _, ok, _ := s.Claim(ctx, []string{"j"}, time.Minute); ok {
		t.Fatal("claimed a live lease")
	}
	if d, ok, _ := s.Wait(ctx, []string{"j"}); !ok || d < 50*time.Second || d > time.Minute {
		t.Fatalf("Wait with a live lease: %v %v", d, ok)
	}
	if err := s.Advance(ctx, 2*time.Minute); err != nil { // the database's clock, moved by the test
		t.Fatal(err)
	}
	b, ok, _ := s.Claim(ctx, []string{"j"}, time.Minute)
	if !ok || b.Attempts != 2 || b.Token == a.Token {
		t.Fatalf("takeover: %+v %v", b, ok)
	}
	if err := s.Done(ctx, a.Token, "j", "k"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("late Done: %v", err)
	}
	if err := s.Renew(ctx, a.Token, "j", "k", time.Minute); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("late Renew: %v", err)
	}
	_ = s.Advance(ctx, 2*time.Minute) // the second holder dies too: attempts are spent
	if _, ok, _ := s.Claim(ctx, []string{"j"}, time.Minute); ok {
		t.Fatal("a third run of a job with two attempts")
	}
	var phase, msg string
	_ = s.Pool.QueryRow(ctx, `SELECT phase, last_error FROM job WHERE name='j' AND key='k'`).Scan(&phase, &msg)
	if phase != "failed" || msg != "attempts exhausted" {
		t.Fatalf("final: %s %s", phase, msg)
	}
}

func TestS5ShutdownAndEvery(t *testing.T) {
	s, ctx := setup(t)
	_, _ = s.Put(ctx, "j", "k", time.Now().Add(-time.Second), 0, 5)
	c, _, _ := s.Claim(ctx, []string{"j"}, time.Minute)
	if err := s.Shutdown(ctx, c.Token, "j", "k"); err != nil {
		t.Fatal(err)
	}
	var attempts int
	var phase string
	_ = s.Pool.QueryRow(ctx, `SELECT phase, attempts FROM job WHERE name='j' AND key='k'`).Scan(&phase, &attempts)
	if phase != "queued" || attempts != 0 {
		t.Fatalf("after shutdown: %s %d", phase, attempts)
	}
	if d, ok, _ := s.Wait(ctx, []string{"j"}); !ok || d != 0 {
		t.Fatalf("available now: %v %v", d, ok)
	}
	// Every: an anchored schedule with an outage of a day: one run, phase kept.
	anchor := time.Now().Add(-time.Hour).Truncate(time.Second)
	_, _ = s.Put(ctx, "e", "k", anchor, time.Hour, 5)
	if _, ok, _ := s.Claim(ctx, []string{"e"}, time.Minute); !ok {
		t.Fatal("no first tick")
	}
	_ = s.Advance(ctx, 24*time.Hour+20*time.Minute)
	// The first run's lease ended in the outage; take it over, finish it as an
	// exhausted run to queue the next tick through nextTick.
	if _, err := s.Pool.Exec(ctx, `UPDATE job SET attempts = max_attempts WHERE name='e'`); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Claim(ctx, []string{"e"}, time.Minute); ok {
		t.Fatal("an exhausted Every run was claimed")
	}
	var wake time.Time
	var ph string
	_ = s.Pool.QueryRow(ctx, `SELECT phase, wake_at FROM job WHERE name='e'`).Scan(&ph, &wake)
	if ph != "queued" {
		t.Fatalf("Every after an exhausted run: %s", ph)
	}
	if off := wake.Sub(anchor) % time.Hour; off != 0 {
		t.Fatalf("the phase moved: next tick %v is %v off the anchor grid", wake, off)
	}
	t.Logf("next tick %v, %.1f h after the anchor", wake.UTC().Format(time.RFC3339), wake.Sub(anchor).Hours())
}
