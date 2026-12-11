package pgx_test

import (
	"context"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/epistemer/errors"
	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
	"github.com/epistemer/jobs/pgx"
	"github.com/epistemer/jobs/storetest"
)

// The tests need a PostgreSQL database they may wipe, named by JOBS_PG_DSN,
// for example postgres://postgres@localhost:5432/jobs. CI runs them on
// PostgreSQL 16; without the variable they skip.
func dsn(t *testing.T) string {
	t.Helper()
	d := os.Getenv("JOBS_PG_DSN")
	if d == "" {
		t.Skip("JOBS_PG_DSN is not set")
	}
	return d
}

const drop = `DROP TABLE IF EXISTS jobs; DROP FUNCTION IF EXISTS jobs_now(); DROP TABLE IF EXISTS jobs_clock;`

// fresh returns a pool on a database with a fresh schema.
func fresh(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, drop); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, pgx.Schema); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestConformance(t *testing.T) {
	dsn(t)
	storetest.Run(t, func(t *testing.T, c *jobstest.Clock) jobs.Store {
		s, err := pgx.New(fresh(t), pgx.WithTestClock())
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Follow(c); err != nil {
			t.Fatal(err)
		}
		return s
	})
}

func TestMigrationsAreSchema(t *testing.T) {
	up, err := fs.ReadFile(pgx.Migrations, "migrations/0001_jobs.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if string(up) != pgx.Schema {
		t.Error("migrations/0001_jobs.up.sql differs from Schema")
	}
	down, err := fs.ReadFile(pgx.Migrations, "migrations/0001_jobs.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(strings.ReplaceAll(string(down), "\n", " ")) != drop {
		t.Errorf("migrations/0001_jobs.down.sql is %q", down)
	}
}

func TestSchemaChecked(t *testing.T) {
	pool := fresh(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `COMMENT ON TABLE jobs IS 'epistemer/jobs schema 0'`); err != nil {
		t.Fatal(err)
	}
	if _, err := pgx.New(pool); !errors.Is(err, jobs.ErrSchema) {
		t.Errorf("old schema: New = %v, want ErrSchema", err)
	}
	if _, err := pool.Exec(ctx, drop); err != nil {
		t.Fatal(err)
	}
	if _, err := pgx.New(pool); !errors.Is(err, jobs.ErrSchema) {
		t.Errorf("no schema: New = %v, want ErrSchema", err)
	}
	if _, err := pgx.New(nil); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("no pool: New = %v, want ErrInvalid", err)
	}
	s, err := pgx.New(fresh(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Follow(jobstest.NewClock(time.Now())); err == nil {
		t.Error("Follow on a store without WithTestClock should fail")
	}
}

type settings struct{}

func (settings) JobsConcurrency() int               { return 2 }
func (settings) JobsLease() time.Duration           { return time.Minute }
func (settings) JobsMaxAttempts() int               { return 3 }
func (settings) JobsRetryMaxBackoff() time.Duration { return time.Hour }
func (settings) JobsPoll() time.Duration            { return time.Second }
func (settings) JobsShutdownTimeout() time.Duration { return 5 * time.Second }
func (settings) JobsRetention() time.Duration       { return 24 * time.Hour }
func (settings) JobsScheduleEvery() jobs.Timing     { return jobs.Anchored }

func TestEnqueue(t *testing.T) {
	pool := fresh(t)
	ctx := context.Background()
	s, err := pgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	j, err := jobs.New(s, settings{})
	if err != nil {
		t.Fatal(err)
	}
	ran := map[string]bool{}
	j.Handle("mail.send", func(ctx context.Context, r jobs.Run) error {
		if _, ok := pgx.Tx(ctx); !ok {
			t.Error("a task on the pgx store has no transaction")
		}
		ran[r.Key] = true
		return nil
	})
	if _, ok := pgx.Tx(ctx); ok {
		t.Error("Tx outside a run should be false")
	}
	for _, c := range []struct {
		key    string
		commit bool
	}{{"kept", true}, {"dropped", false}} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := pgx.Enqueue(ctx, tx, jobs.Job{Name: "mail.send", Key: c.key, Schedule: jobs.At(time.Now().Add(-time.Second))}); err != nil {
			t.Fatal(err)
		}
		if c.commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := pgx.Enqueue(ctx, nil, jobs.Job{Name: "mail.send", Key: "x"}); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("Enqueue with no transaction = %v", err)
	}
	if n, err := j.RunDue(ctx); err != nil || n != 1 {
		t.Fatalf("RunDue = %d, %v; want 1", n, err)
	}
	if !ran["kept"] || ran["dropped"] {
		t.Errorf("ran %v; want only the committed job", ran)
	}
	if _, err := s.Get(ctx, "mail.send", "dropped"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("rolled back job: Get = %v", err)
	}
}

// A task that hides a failed statement leaves the run's transaction aborted:
// the commit fails, and the run is a failed attempt, not a stuck one.
func TestFailedCommitRetries(t *testing.T) {
	pool := fresh(t)
	ctx := context.Background()
	s, err := pgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	j, err := jobs.New(s, settings{})
	if err != nil {
		t.Fatal(err)
	}
	j.Handle("bad.sql", func(ctx context.Context, r jobs.Run) error {
		tx, _ := pgx.Tx(ctx)
		_, _ = tx.Exec(ctx, `SELECT 1/0`) // the error is hidden
		return nil
	})
	if err := j.Schedule(ctx, jobs.Job{Name: "bad.sql", Key: "1", Schedule: jobs.At(time.Now().Add(-time.Second))}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.RunDue(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := s.Get(ctx, "bad.sql", "1")
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != jobs.Queued || st.Attempts != 1 || st.LastError == "" {
		t.Errorf("after a failed commit: phase %v, attempts %d, last error %q; want queued, 1, an error", st.Phase, st.Attempts, st.LastError)
	}
}
