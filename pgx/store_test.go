package pgx_test

import (
	"context"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	pgx5 "github.com/jackc/pgx/v5"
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

var mailKind = jobs.Declare("test.mail")

// The record a WhenFailed func writes is often the one the attempt had just
// changed: its transaction is over by then, so nothing waits on its lock, and the
// record and the job end in one commit.
func TestWhenFailedWritesTheAttemptsRecord(t *testing.T) {
	pool := fresh(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS mails; CREATE TABLE mails (key text PRIMARY KEY, state text NOT NULL, phase text)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DROP TABLE mails`) })
	s, err := pgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	j, err := jobs.New(s, settings{})
	if err != nil {
		t.Fatal(err)
	}
	j.HandleKind(mailKind, func(ctx context.Context, r jobs.Run) error {
		tx, _ := pgx.Tx(ctx)
		if _, err := tx.Exec(ctx, `UPDATE mails SET state = 'sending' WHERE key = $1`, r.Key); err != nil {
			return err
		}
		return jobs.Permanent(errors.New("no such address"))
	})
	j.WhenFailed(mailKind, func(ctx context.Context, r jobs.Run, st jobs.State) error {
		tx, ok := pgx.Tx(ctx)
		if !ok {
			t.Error("a WhenFailed func on the pgx store has no transaction")
			return errors.New("no transaction")
		}
		_, err := tx.Exec(ctx, `UPDATE mails SET state = 'not sent: ' || $2,
			phase = (SELECT phase FROM jobs WHERE name = $3 AND key = $1) WHERE key = $1`, r.Key, st.LastError, r.Name)
		return err
	})
	err = pgx5.BeginFunc(ctx, pool, func(tx pgx5.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO mails (key, state) VALUES ('1', 'queued')`); err != nil {
			return err
		}
		return pgx.Enqueue(ctx, tx, mailKind.Job("1", jobs.At(time.Now().Add(-time.Second))))
	})
	if err != nil {
		t.Fatal(err)
	}
	took := time.Now()
	if _, err := j.RunDue(ctx); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(took); d > 4*time.Second {
		t.Errorf("the func waited %v: for the attempt's lock?", d)
	}
	var state, phase string
	if err := pool.QueryRow(ctx, `SELECT state, phase FROM mails WHERE key = '1'`).Scan(&state, &phase); err != nil {
		t.Fatal(err)
	}
	if state != "not sent: no such address" || phase != "running" {
		t.Errorf("the record: %q, written while the job was %q", state, phase)
	}
	jobstest.AssertFailed(t, j, mailKind.Name(), "1", "no such address")
}

// A statement of the func's that fails, even one whose error it hides, keeps the
// run's end back too: the job isn't Failed with the record still "queued".
func TestWhenFailedHiddenError(t *testing.T) {
	ctx := context.Background()
	s, err := pgx.New(fresh(t))
	if err != nil {
		t.Fatal(err)
	}
	j, err := jobs.New(s, settings{})
	if err != nil {
		t.Fatal(err)
	}
	j.HandleKind(mailKind, func(context.Context, jobs.Run) error { return jobs.Permanent(errors.New("no such address")) })
	j.WhenFailed(mailKind, func(ctx context.Context, _ jobs.Run, _ jobs.State) error {
		tx, _ := pgx.Tx(ctx)
		_, _ = tx.Exec(ctx, `SELECT 1/0`)
		return nil
	})
	if err := j.Schedule(ctx, mailKind.Job("1", jobs.At(time.Now().Add(-time.Second)))); err != nil {
		t.Fatal(err)
	}
	if _, err := j.RunDue(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := s.Get(ctx, mailKind.Name(), "1")
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != jobs.Queued || st.LastError != "no such address" || st.Attempts != 1 {
		t.Errorf("after a func that hid an error: %+v", st)
	}
}
