// Package pgx is jobs' PostgreSQL store (interface §5.1): jobs live in the
// app's own database, a run's tasks share one transaction that commits with
// the run's outcome, and Enqueue puts a job in the caller's transaction.
//
//	store, err := pgx.New(pool) // after applying pgx.Schema
//	j, err := jobs.New(store, settings)
//	j.Handle("invoice.close", func(ctx context.Context, r jobs.Run) error {
//		tx, _ := pgx.Tx(ctx) // the run's transaction
//		_, err := tx.Exec(ctx, "UPDATE invoices SET closed = true WHERE id = $1", r.Key)
//		return err
//	})
package pgx

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/epistemer/errors"
	pgx5 "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/epistemer/jobs"
)

// Store is the PostgreSQL jobs.Store.
type Store struct {
	pool      *pgxpool.Pool
	testClock bool
	mu        sync.Mutex
}

var _ jobs.Store = (*Store)(nil)

// Option changes New.
type Option func(*options)

type options struct{ testClock bool }

// WithTestClock makes the store's clock one a test moves: jobs_now() reads
// the skew in jobs_clock, which Follow sets from a jobstest.Clock.
// Production leaves it off, and the skew stays zero (the database's time).
func WithTestClock() Option { return func(o *options) { o.testClock = true } }

// New returns a Store over the app's pool. The caller applies Schema (or the
// files of Migrations) with its own migration tool (neozp D12 R3); New checks
// the schema's version and returns jobs.ErrSchema if it is missing or older.
func New(pool *pgxpool.Pool, opts ...Option) (*Store, error) {
	if pool == nil {
		return nil, jobs.ErrInvalid.Wrap(fmt.Errorf("pgx.New: no pool"))
	}
	var o options
	for _, f := range opts {
		if f != nil {
			f(&o)
		}
	}
	var comment *string
	err := pool.QueryRow(context.Background(),
		`SELECT obj_description(to_regclass('jobs'), 'pg_class') WHERE to_regclass('jobs') IS NOT NULL`).Scan(&comment)
	if err != nil && !errors.Is(err, pgx5.ErrNoRows) {
		return nil, err
	}
	v := 0
	if comment != nil {
		v, _ = strconv.Atoi(strings.TrimPrefix(*comment, "epistemer/jobs schema "))
	}
	if v < SchemaVersion {
		return nil, jobs.ErrSchema.Wrap(fmt.Errorf("found schema %d, want %d: apply pgx.Schema or pgx.Migrations", v, SchemaVersion))
	}
	return &Store{pool: pool, testClock: o.testClock}, nil
}

// Follow makes the database's jobs_now() follow c, a jobstest.Clock: it is
// set to c's time now and after every Advance. Only a store built
// WithTestClock follows a clock (amendment A4).
func (s *Store) Follow(c interface{ Watch(func(now time.Time)) }) error {
	if !s.testClock {
		return fmt.Errorf("pgx: Follow needs a store built WithTestClock")
	}
	var first error
	once := true
	c.Watch(func(now time.Time) {
		_, err := s.pool.Exec(context.Background(), `UPDATE jobs_clock SET skew = $1::timestamptz - statement_timestamp()`, now)
		if once {
			first, once = err, false
			return
		}
		if err != nil {
			panic(fmt.Sprintf("pgx: moving the test clock: %v", err))
		}
	})
	return first
}

// querier is a pool or a transaction.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx5.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx5.Row
}

type txKey struct{}

type txValue struct {
	store *Store
	tx    pgx5.Tx
}

// Tx returns the transaction a task of a run is running in. ok is false outside
// a run on this store (and always on a store with no transactions).
func Tx(ctx context.Context) (pgx5.Tx, bool) {
	v, ok := ctx.Value(txKey{}).(txValue)
	if !ok {
		return nil, false
	}
	return v.tx, true
}

// q returns the run's transaction when ctx is a task's on this store, else
// the pool (amendment A3).
func (s *Store) q(ctx context.Context) querier {
	if v, ok := ctx.Value(txKey{}).(txValue); ok && v.store == s {
		return v.tx
	}
	return s.pool
}

const stateCols = `name, key, phase, sched_kind, sched_at, every_ns, timing, scheduled_at, wake_at, attempts, last_error, run_id, finished_at`

func scanState(row pgx5.Row) (jobs.State, error) {
	var (
		st             jobs.State
		phase          string
		kind, timing   int16
		at, scheduled  time.Time
		every          int64
		wake, finished *time.Time
	)
	if err := row.Scan(&st.Name, &st.Key, &phase, &kind, &at, &every, &timing, &scheduled, &wake, &st.Attempts, &st.LastError, &st.RunID, &finished); err != nil {
		return jobs.State{}, err
	}
	sc, err := jobs.RestoreSchedule(jobs.ScheduleKind(kind), at, time.Duration(every), jobs.Timing(timing))
	if err != nil {
		return jobs.State{}, err
	}
	p, ok := jobs.ParsePhase(phase)
	if !ok {
		return jobs.State{}, fmt.Errorf("pgx: unknown phase %q", phase)
	}
	st.Phase, st.Schedule, st.ScheduledAt = p, sc, scheduled
	if p == jobs.Queued && wake != nil {
		st.AvailableAt = *wake
	}
	if finished != nil {
		st.Finished = *finished
	}
	return st, nil
}

func optTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

const putSQL = `
INSERT INTO jobs (name, key, phase, sched_kind, sched_at, every_ns, timing, payload, max_attempts, timeout_ns,
                  not_after, scheduled_at, wake_at, attempts, token, run_id, last_error, cancel_requested, finished_at)
VALUES ($1, $2, 'queued', $3, COALESCE($4, jobs_now()), $5, $6, $7, $8, $9,
        $10, COALESCE($4, jobs_now()), COALESCE($4, jobs_now()), 0, NULL, $11, '', false, NULL)
ON CONFLICT (name, key) DO UPDATE SET
    phase = 'queued', sched_kind = EXCLUDED.sched_kind, sched_at = EXCLUDED.sched_at, every_ns = EXCLUDED.every_ns,
    timing = EXCLUDED.timing, payload = EXCLUDED.payload, max_attempts = EXCLUDED.max_attempts,
    timeout_ns = EXCLUDED.timeout_ns, not_after = EXCLUDED.not_after, scheduled_at = EXCLUDED.scheduled_at,
    wake_at = EXCLUDED.wake_at, attempts = 0, token = NULL, run_id = EXCLUDED.run_id, last_error = '',
    cancel_requested = false, finished_at = NULL
  WHERE jobs.phase <> 'running'
RETURNING ` + stateCols

func put(ctx context.Context, q querier, j jobs.Job) (jobs.State, error) {
	if err := j.Validate(); err != nil {
		return jobs.State{}, err
	}
	sc := j.Schedule
	st, err := scanState(q.QueryRow(ctx, putSQL, j.Name, j.Key, int16(sc.Kind()), optTime(sc.At()), int64(sc.Interval()),
		int16(sc.Timing()), j.Payload, j.MaxAttempts, int64(j.Timeout), optTime(j.NotAfter), jobs.NewRunID()))
	if errors.Is(err, pgx5.ErrNoRows) {
		return jobs.State{}, jobs.ErrRunning
	}
	return st, err
}

// Put creates or moves a job; jobs.ErrRunning if it is running.
func (s *Store) Put(ctx context.Context, j jobs.Job) (jobs.State, error) {
	return put(ctx, s.q(ctx), j)
}

// Enqueue puts job in the caller's own transaction: the business change and its
// job commit together. The runner sees it at the next poll. A zero MaxAttempts,
// or an Every schedule's zero timing, is read from the runner's settings when
// the job runs.
func Enqueue(ctx context.Context, tx pgx5.Tx, j jobs.Job) error {
	if tx == nil {
		return jobs.ErrInvalid.Wrap(fmt.Errorf("pgx.Enqueue: no transaction"))
	}
	_, err := put(ctx, tx, j)
	return err
}

// Delete deletes a queued or finished job.
func (s *Store) Delete(ctx context.Context, name, key string) error {
	q := s.q(ctx)
	tag, err := q.Exec(ctx, `DELETE FROM jobs WHERE name = $1 AND key = $2 AND phase <> 'running'`, name, key)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	if _, err := s.Get(ctx, name, key); err != nil {
		return err
	}
	return jobs.ErrRunning
}

// Get returns a job's state; jobs.ErrNotFound if there is none.
func (s *Store) Get(ctx context.Context, name, key string) (jobs.State, error) {
	st, err := scanState(s.q(ctx).QueryRow(ctx, `SELECT `+stateCols+` FROM jobs WHERE name = $1 AND key = $2`, name, key))
	if errors.Is(err, pgx5.ErrNoRows) {
		return jobs.State{}, jobs.ErrNotFound
	}
	return st, err
}

// List returns a page of jobs in order of name and key.
func (s *Store) List(ctx context.Context, f jobs.Filter) ([]jobs.State, string, error) {
	var after *[2]string
	if f.Cursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(f.Cursor)
		name, key, ok := strings.Cut(string(b), "\x00")
		if err != nil || !ok {
			return nil, "", jobs.ErrInvalid.Wrap(fmt.Errorf("pgx: bad cursor"))
		}
		after = &[2]string{name, key}
	}
	phases := make([]string, 0, len(f.Phases))
	for _, p := range f.Phases {
		phases = append(phases, p.String())
	}
	limit := f.PageLimit()
	args := []any{f.Name, phases, limit + 1}
	cond := ""
	if after != nil {
		cond = ` AND (name, key) > ($4, $5)`
		args = append(args, after[0], after[1])
	}
	rows, err := s.q(ctx).Query(ctx, `SELECT `+stateCols+` FROM jobs
		WHERE ($1 = '' OR name = $1) AND (cardinality($2::text[]) = 0 OR phase = ANY($2))`+cond+`
		ORDER BY name, key LIMIT $3`, args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var page []jobs.State
	for rows.Next() {
		st, err := scanState(rows)
		if err != nil {
			return nil, "", err
		}
		page = append(page, st)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(page) > limit {
		page = page[:limit]
		last := page[limit-1]
		next = base64.RawURLEncoding.EncodeToString([]byte(last.Name + "\x00" + last.Key))
	}
	return page, next, nil
}

const dueSQL = `name = ANY($1) AND phase IN ('queued', 'running') AND wake_at <= jobs_now()`

// Claim claims the earliest available job among names: it looks first, then
// locks one row with SKIP LOCKED and sets Running, a new token, the lease and
// Attempts + 1, in a short transaction of its own.
func (s *Store) Claim(ctx context.Context, names []string, lease time.Duration) (jobs.Claim, bool, error) {
	if len(names) == 0 {
		return jobs.Claim{}, false, nil
	}
	var due bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE `+dueSQL+`)`, names).Scan(&due); err != nil || !due {
		return jobs.Claim{}, false, err
	}
	var c jobs.Claim
	var found bool
	err := pgx5.BeginFunc(ctx, s.pool, func(tx pgx5.Tx) error {
		var name, key string
		err := tx.QueryRow(ctx, `SELECT name, key FROM jobs WHERE `+dueSQL+`
			ORDER BY wake_at, name, key FOR UPDATE SKIP LOCKED LIMIT 1`, names).Scan(&name, &key)
		if errors.Is(err, pgx5.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var (
			kind, timing   int16
			at             time.Time
			every, timeout int64
			notAfter       *time.Time
			lastError      string
			r              jobs.Run
		)
		// A held run (max_attempts below 0) is over: its claim isn't an attempt.
		err = tx.QueryRow(ctx, `UPDATE jobs SET phase = 'running', attempts = attempts + (max_attempts >= 0)::int, token = gen_random_uuid(),
				wake_at = jobs_now() + make_interval(secs => $3)
			WHERE name = $1 AND key = $2
			RETURNING sched_kind, sched_at, every_ns, timing, payload, max_attempts, timeout_ns, not_after,
				scheduled_at, attempts, run_id, token::text, wake_at, cancel_requested, last_error`, name, key, lease.Seconds()).
			Scan(&kind, &at, &every, &timing, &r.Payload, &r.MaxAttempts, &timeout, &notAfter,
				&r.ScheduledAt, &r.Attempt, &r.ID, &c.Token, &c.LeaseEnd, &c.CancelRequested, &lastError)
		if err != nil {
			return err
		}
		sc, err := jobs.RestoreSchedule(jobs.ScheduleKind(kind), at, time.Duration(every), jobs.Timing(timing))
		if err != nil {
			return err
		}
		r.Name, r.Key, r.Schedule, r.Timeout = name, key, sc, time.Duration(timeout)
		if notAfter != nil {
			r.NotAfter = *notAfter
		}
		r.IdempotencyKey = jobs.IdempotencyKey(name, key, r.ID)
		if r.MaxAttempts < 0 {
			r.MaxAttempts = -r.MaxAttempts - 1
			c.Ended, c.LastError = jobs.OutcomeFailed, lastError
			if r.Attempt == 0 {
				c.Ended = jobs.OutcomeExpired
			}
		}
		c.Run, c.Timeout, found = r, r.Timeout, true
		return nil
	})
	if err != nil || !found {
		return jobs.Claim{}, false, err
	}
	return c, true, nil
}

// validToken reports whether t looks like a token Claim made: a UUID's text.
func validToken(t string) bool {
	if len(t) != 36 {
		return false
	}
	for i, c := range t {
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if c != '-' {
				return false
			}
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
		default:
			return false
		}
	}
	return true
}

// Renew extends the lease of the run holding token.
func (s *Store) Renew(ctx context.Context, token string, lease time.Duration) error {
	if !validToken(token) {
		return jobs.ErrLeaseLost
	}
	var cancel bool
	err := s.pool.QueryRow(ctx, `UPDATE jobs SET wake_at = jobs_now() + make_interval(secs => $2)
		WHERE token = $1::uuid AND phase = 'running' RETURNING cancel_requested`, token, lease.Seconds()).Scan(&cancel)
	switch {
	case errors.Is(err, pgx5.ErrNoRows):
		return jobs.ErrLeaseLost
	case err != nil:
		return err
	case cancel:
		return jobs.ErrCancelRequested
	}
	return nil
}

// outcome writes o for the run holding token, in q (a transaction).
//
// A held outcome (amendment A9) needs no column of its own, so a database with
// schema 1 stays as it is: max_attempts n becomes -(n+1) while the run is over
// and its end is still to be written, and attempts is 0 when that end is Expired,
// whose tasks never ran.
func outcome(ctx context.Context, q querier, token string, o jobs.Outcome) error {
	if !validToken(token) {
		return jobs.ErrLeaseLost
	}
	var cancel bool
	err := q.QueryRow(ctx, `SELECT cancel_requested FROM jobs WHERE token = $1::uuid AND phase = 'running' FOR UPDATE`, token).Scan(&cancel)
	if errors.Is(err, pgx5.ErrNoRows) {
		return jobs.ErrLeaseLost
	}
	if err != nil {
		return err
	}
	kind := o.Kind
	if cancel {
		kind = jobs.OutcomeCancelled
	}
	const plain = `max_attempts = CASE WHEN max_attempts < 0 THEN -max_attempts - 1 ELSE max_attempts END, `
	const end = plain + `wake_at = NULL, token = NULL, cancel_requested = false, finished_at = jobs_now()`
	const next = plain + `phase = 'queued', scheduled_at = $2, wake_at = $2, attempts = 0, run_id = $3, token = NULL,
		last_error = $4, cancel_requested = false, finished_at = NULL`
	var sql string
	args := []any{token}
	switch {
	case o.Held && (kind == jobs.OutcomeFailed || kind == jobs.OutcomeExpired):
		sql = `phase = 'queued', wake_at = jobs_now() + make_interval(secs => $2), token = NULL,
			last_error = CASE WHEN $3 = '' THEN last_error ELSE $3 END,
			max_attempts = CASE WHEN max_attempts < 0 THEN max_attempts ELSE -max_attempts - 1 END,
			attempts = CASE WHEN $4 THEN 0 ELSE attempts END`
		args = append(args, max(o.After, 0).Seconds(), o.Err, kind == jobs.OutcomeExpired)
	case kind == jobs.OutcomeDone && !o.Next.IsZero():
		sql, args = next, append(args, o.Next, jobs.NewRunID(), "")
	case kind == jobs.OutcomeDone:
		sql = `phase = 'done', last_error = '', ` + end
	case kind == jobs.OutcomeRetry:
		sql, args = `phase = 'queued', wake_at = jobs_now() + make_interval(secs => $2), token = NULL, last_error = $3`,
			append(args, max(o.After, 0).Seconds(), o.Err)
	case kind == jobs.OutcomeFailed && !o.Next.IsZero():
		sql, args = next, append(args, o.Next, jobs.NewRunID(), o.Err)
	case kind == jobs.OutcomeFailed:
		sql, args = `phase = 'failed', last_error = $2, `+end, append(args, o.Err)
	case kind == jobs.OutcomeCancelled:
		sql, args = `phase = 'cancelled', last_error = CASE WHEN $2 = '' THEN last_error ELSE $2 END, `+end, append(args, o.Err)
	case kind == jobs.OutcomeRequeue:
		sql = `phase = 'queued', wake_at = jobs_now(), token = NULL,
			attempts = CASE WHEN max_attempts < 0 THEN attempts ELSE greatest(attempts - 1, 0) END`
	case kind == jobs.OutcomeExpired:
		sql = `phase = 'expired', ` + end
	default:
		return jobs.ErrInvalid.Wrap(fmt.Errorf("pgx: unknown outcome %d", o.Kind))
	}
	_, err = q.Exec(ctx, `UPDATE jobs SET `+sql+` WHERE token = $1::uuid AND phase = 'running'`, args...)
	return err
}

// Finish writes an outcome with no scope, in a transaction of its own.
func (s *Store) Finish(ctx context.Context, token string, o jobs.Outcome) error {
	return pgx5.BeginFunc(ctx, s.pool, func(tx pgx5.Tx) error { return outcome(ctx, tx, token, o) })
}

// RequestCancel withdraws a queued job, or marks a running one for its runner.
func (s *Store) RequestCancel(ctx context.Context, name, key string) (jobs.CancelResult, error) {
	var phase string
	err := s.q(ctx).QueryRow(ctx, `UPDATE jobs SET
			cancel_requested = cancel_requested OR phase = 'running',
			finished_at = CASE WHEN phase = 'queued' THEN jobs_now() ELSE finished_at END,
			wake_at = CASE WHEN phase = 'queued' THEN NULL ELSE wake_at END,
			phase = CASE WHEN phase = 'queued' THEN 'cancelled' ELSE phase END
		WHERE name = $1 AND key = $2 RETURNING phase`, name, key).Scan(&phase)
	switch {
	case errors.Is(err, pgx5.ErrNoRows):
		return 0, jobs.ErrNotFound
	case err != nil:
		return 0, err
	case phase == "running":
		return jobs.CancelRequested, nil
	}
	return jobs.CancelledQueued, nil
}

// Wait returns how long until the earliest wake among names, on the database's clock.
func (s *Store) Wait(ctx context.Context, names []string) (time.Duration, bool, error) {
	var secs *float64
	err := s.pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM min(wake_at) - jobs_now())::float8 FROM jobs
		WHERE name = ANY($1) AND phase IN ('queued', 'running')`, names).Scan(&secs)
	if err != nil || secs == nil {
		return 0, false, err
	}
	return max(time.Duration(*secs*float64(time.Second)), 0), true, nil
}

// Prune deletes finished jobs that finished before finishedBefore.
func (s *Store) Prune(ctx context.Context, finishedBefore time.Time) (int, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE phase IN ('done', 'failed', 'cancelled', 'expired') AND finished_at < $1`, finishedBefore)
	return int(tag.RowsAffected()), err
}

// Begin opens the run's transaction, on another connection of the pool than
// the claim's, without locking the job's row, so the heartbeat can renew it.
func (s *Store) Begin(ctx context.Context, c jobs.Claim) (jobs.Scope, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &scope{s: s, tx: tx, token: c.Token}, nil
}

type scope struct {
	s     *Store
	tx    pgx5.Tx
	token string
	done  bool
}

func (sc *scope) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, txKey{}, txValue{store: sc.s, tx: sc.tx})
}

// Commit writes the outcome in the run's transaction and commits both; on a
// stale token the transaction rolls back and Commit is jobs.ErrLeaseLost. A
// Failed or Expired outcome of a run somebody cancelled meanwhile rolls back too,
// as jobs.ErrCancelRequested: a WhenFailed func's writes never go with a
// Cancelled job.
func (sc *scope) Commit(ctx context.Context, o jobs.Outcome) error {
	if sc.done {
		return jobs.ErrLeaseLost
	}
	sc.done = true
	var err error
	if o.Kind == jobs.OutcomeFailed || o.Kind == jobs.OutcomeExpired {
		err = notCancelled(ctx, sc.tx, sc.token)
	}
	if err == nil {
		err = outcome(ctx, sc.tx, sc.token, o)
	}
	if err != nil {
		_ = sc.tx.Rollback(context.WithoutCancel(ctx))
		return err
	}
	return sc.tx.Commit(ctx)
}

// notCancelled locks the run's row and is jobs.ErrCancelRequested when somebody
// asked for its cancellation.
func notCancelled(ctx context.Context, tx pgx5.Tx, token string) error {
	if !validToken(token) {
		return jobs.ErrLeaseLost
	}
	var cancel bool
	err := tx.QueryRow(ctx, `SELECT cancel_requested FROM jobs WHERE token = $1::uuid AND phase = 'running' FOR UPDATE`, token).Scan(&cancel)
	switch {
	case errors.Is(err, pgx5.ErrNoRows):
		return jobs.ErrLeaseLost
	case err != nil:
		return err
	case cancel:
		return jobs.ErrCancelRequested
	}
	return nil
}

// Rollback discards the tasks' effects and writes the outcome on its own; a zero
// one isn't written, and the run stays claimed.
func (sc *scope) Rollback(ctx context.Context, o jobs.Outcome) error {
	if !sc.done {
		sc.done = true
		_ = sc.tx.Rollback(context.WithoutCancel(ctx))
	}
	if o.Kind == 0 {
		return nil
	}
	return sc.s.Finish(ctx, sc.token, o)
}

func (sc *scope) Transactional() bool { return true }
