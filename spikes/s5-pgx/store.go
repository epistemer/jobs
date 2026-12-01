// Package spike is S5: jobs/pgx's methods against the brief's Store, written
// as the SQL they would be and run against a PostgreSQL service.
package spike

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrLeaseLost = errors.New("jobs: lease lost")

type Store struct{ Pool *pgxpool.Pool }

type Claimed struct {
	Name, Key, RunID, Token string
	Attempts                int
}

// Claim is Confab's query with three changes: the database's clock
// (jobs_now()), a fresh token, and the exhausted-job rule folded into the
// same statement so a poison job is failed (or, for Every, its run is) and
// the loop looks again.
func (s *Store) Claim(ctx context.Context, names []string, lease time.Duration) (Claimed, bool, error) {
	for {
		tx, err := s.Pool.Begin(ctx)
		if err != nil {
			return Claimed{}, false, err
		}
		var c Claimed
		var attempts, max int
		var every int64
		var anchor time.Time
		err = tx.QueryRow(ctx, `
			SELECT name, key, attempts, max_attempts, every_ns, anchor_at
			  FROM job
			 WHERE name = ANY($1) AND phase IN ('queued','running') AND wake_at <= jobs_now()
			 ORDER BY wake_at
			 FOR UPDATE SKIP LOCKED LIMIT 1`, names).Scan(&c.Name, &c.Key, &attempts, &max, &every, &anchor)
		if errors.Is(err, pgx.ErrNoRows) {
			_ = tx.Rollback(ctx)
			return Claimed{}, false, nil
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return Claimed{}, false, err
		}
		var phase string
		_ = tx.QueryRow(ctx, `SELECT phase FROM job WHERE name=$1 AND key=$2`, c.Name, c.Key).Scan(&phase)
		if phase == "running" && attempts >= max {
			// A run that kills its process can't loop for ever.
			if every > 0 {
				_, err = tx.Exec(ctx, nextTick, c.Name, c.Key, "attempts exhausted")
			} else {
				_, err = tx.Exec(ctx, `UPDATE job SET phase='failed', wake_at=NULL, token=NULL, finished_at=jobs_now(), last_error='attempts exhausted' WHERE name=$1 AND key=$2`, c.Name, c.Key)
			}
			if err != nil {
				_ = tx.Rollback(ctx)
				return Claimed{}, false, err
			}
			if err := tx.Commit(ctx); err != nil {
				return Claimed{}, false, err
			}
			continue
		}
		err = tx.QueryRow(ctx, `
			UPDATE job SET phase='running', attempts = attempts + 1, token = gen_random_uuid(),
			       wake_at = jobs_now() + make_interval(secs => $3)
			 WHERE name=$1 AND key=$2
			RETURNING run_id, token::text, attempts`, c.Name, c.Key, lease.Seconds()).Scan(&c.RunID, &c.Token, &c.Attempts)
		if err != nil {
			_ = tx.Rollback(ctx)
			return Claimed{}, false, err
		}
		return c, true, tx.Commit(ctx)
	}
}

// nextTick queues an Every job's next run: the first anchor + k·d after now.
const nextTick = `
	UPDATE job SET phase='queued', attempts=0, token=NULL, run_id=md5(random()::text), last_error=COALESCE(NULLIF($3,''), last_error),
	       scheduled_at = anchor_at + (floor(extract(epoch from (jobs_now() - anchor_at)) * 1e9 / every_ns) + 1) * make_interval(secs => every_ns / 1e9),
	       wake_at      = anchor_at + (floor(extract(epoch from (jobs_now() - anchor_at)) * 1e9 / every_ns) + 1) * make_interval(secs => every_ns / 1e9)
	 WHERE name=$1 AND key=$2`

// Renew and Finish name the token: zero rows is ErrLeaseLost.
func (s *Store) Renew(ctx context.Context, token, name, key string, lease time.Duration) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE job SET wake_at = jobs_now() + make_interval(secs => $4) WHERE name=$2 AND key=$3 AND token=$1::uuid AND phase='running'`, token, name, key, lease.Seconds())
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

func (s *Store) Done(ctx context.Context, token, name, key string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE job SET phase='done', wake_at=NULL, token=NULL, finished_at=jobs_now() WHERE name=$2 AND key=$3 AND token=$1::uuid AND phase='running'`, token, name, key)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

func (s *Store) Retry(ctx context.Context, token, name, key, msg string, backoff time.Duration) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE job SET phase='queued', token=NULL, last_error=$4, wake_at = jobs_now() + make_interval(secs => $5) WHERE name=$2 AND key=$3 AND token=$1::uuid AND phase='running'`, token, name, key, msg, backoff.Seconds())
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

// Shutdown is a handler cut off by the runner's context: queued again,
// available now, the attempt not counted.
func (s *Store) Shutdown(ctx context.Context, token, name, key string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE job SET phase='queued', token=NULL, attempts = attempts - 1, wake_at = jobs_now() WHERE name=$2 AND key=$3 AND token=$1::uuid AND phase='running'`, token, name, key)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

// Wait is how long until the next job or takeover, on the database's clock.
func (s *Store) Wait(ctx context.Context, names []string) (time.Duration, bool, error) {
	var d *float64
	err := s.Pool.QueryRow(ctx, `SELECT extract(epoch from min(wake_at) - jobs_now()) FROM job WHERE name = ANY($1) AND phase IN ('queued','running')`, names).Scan(&d)
	if err != nil || d == nil {
		return 0, false, err
	}
	if *d < 0 {
		*d = 0
	}
	return time.Duration(*d * float64(time.Second)), true, nil
}

// Put upserts by (name, key), refusing a running job (zero rows).
func (s *Store) Put(ctx context.Context, name, key string, at time.Time, every time.Duration, maxAttempts int) (bool, error) {
	tag, err := s.Pool.Exec(ctx, `
		INSERT INTO job (name, key, phase, scheduled_at, wake_at, max_attempts, run_id, every_ns, anchor_at)
		VALUES ($1, $2, 'queued', $3, $3, $5, md5(random()::text), $4, $3)
		ON CONFLICT (name, key) DO UPDATE
		   SET phase='queued', scheduled_at=EXCLUDED.scheduled_at, wake_at=EXCLUDED.wake_at, attempts=0, token=NULL,
		       run_id=EXCLUDED.run_id, every_ns=EXCLUDED.every_ns, anchor_at=EXCLUDED.anchor_at, last_error='', finished_at=NULL
		 WHERE job.phase <> 'running'`, name, key, at, every.Nanoseconds(), maxAttempts)
	return tag.RowsAffected() == 1, err
}

func (s *Store) Advance(ctx context.Context, d time.Duration) error {
	_, err := s.Pool.Exec(ctx, `UPDATE jobs_clock SET skew = skew + make_interval(secs => $1)`, d.Seconds())
	return err
}
