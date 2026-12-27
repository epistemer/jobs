package jobstest

import (
	"context"
	"encoding/base64"
	"slices"
	"sync"
	"time"

	"github.com/epistemer/jobs"
)

// NewStore returns an in-memory Store (no transactions) that passes the
// conformance suite: for tests of an app or of a package built on jobs. It
// has a Now method, so jobs.New takes c as its clock too.
func NewStore(c *Clock) jobs.Store { return &memStore{clock: c, jobs: map[string]*rec{}} }

type memStore struct {
	mu    sync.Mutex
	clock *Clock
	jobs  map[string]*rec
}

type rec struct {
	job         jobs.Job
	phase       jobs.Phase
	scheduledAt time.Time
	wake        time.Time // available while queued, the lease's end while running
	attempts    int
	lastError   string
	runID       string
	token       string
	finished    time.Time
	cancelReq   bool
	ended       jobs.OutcomeKind // a Held outcome's kind (A9)
}

func id(name, key string) string { return name + "\x00" + key }

func (s *memStore) Now() time.Time { return s.clock.Now() }

func (s *memStore) Put(_ context.Context, j jobs.Job) (jobs.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := j.Validate(); err != nil {
		return jobs.State{}, err
	}
	if r, ok := s.jobs[id(j.Name, j.Key)]; ok && r.phase == jobs.Running {
		return jobs.State{}, jobs.ErrRunning
	}
	if j.Schedule.Kind() == jobs.KindEvery && j.Schedule.At().IsZero() {
		sc, err := jobs.RestoreSchedule(jobs.KindEvery, s.clock.Now(), j.Schedule.Interval(), j.Schedule.Timing())
		if err != nil {
			return jobs.State{}, err
		}
		j.Schedule = sc
	}
	j.Payload = slices.Clone(j.Payload)
	first := j.Schedule.At()
	r := &rec{job: j, phase: jobs.Queued, scheduledAt: first, wake: first, runID: jobs.NewRunID()}
	s.jobs[id(j.Name, j.Key)] = r
	return r.state(), nil
}

func (s *memStore) Delete(_ context.Context, name, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.jobs[id(name, key)]
	switch {
	case !ok:
		return jobs.ErrNotFound
	case r.phase == jobs.Running:
		return jobs.ErrRunning
	}
	delete(s.jobs, id(name, key))
	return nil
}

func (s *memStore) Get(_ context.Context, name, key string) (jobs.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.jobs[id(name, key)]
	if !ok {
		return jobs.State{}, jobs.ErrNotFound
	}
	return r.state(), nil
}

func (s *memStore) List(_ context.Context, f jobs.Filter) ([]jobs.State, string, error) {
	after := ""
	if f.Cursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(f.Cursor)
		if err != nil {
			return nil, "", jobs.ErrInvalid.Wrap(err)
		}
		after = string(b)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for k, r := range s.jobs {
		if k <= after && after != "" {
			continue
		}
		if f.Name != "" && r.job.Name != f.Name {
			continue
		}
		if len(f.Phases) > 0 && !slices.Contains(f.Phases, r.phase) {
			continue
		}
		ids = append(ids, k)
	}
	slices.Sort(ids)
	limit := f.PageLimit()
	next := ""
	if len(ids) > limit {
		ids = ids[:limit]
		next = base64.RawURLEncoding.EncodeToString([]byte(ids[limit-1]))
	}
	page := make([]jobs.State, 0, len(ids))
	for _, k := range ids {
		page = append(page, s.jobs[k].state())
	}
	return page, next, nil
}

func (s *memStore) Claim(_ context.Context, names []string, lease time.Duration) (jobs.Claim, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	var best *rec
	for _, r := range s.jobs {
		if !slices.Contains(names, r.job.Name) || (r.phase != jobs.Queued && r.phase != jobs.Running) || r.wake.After(now) {
			continue
		}
		if best == nil || r.wake.Before(best.wake) || (r.wake.Equal(best.wake) && id(r.job.Name, r.job.Key) < id(best.job.Name, best.job.Key)) {
			best = r
		}
	}
	if best == nil {
		return jobs.Claim{}, false, nil
	}
	best.phase = jobs.Running
	if best.ended == 0 {
		best.attempts++
	}
	best.token = jobs.NewRunID()
	best.wake = now.Add(lease)
	j := best.job
	j.Payload = slices.Clone(j.Payload)
	c := jobs.Claim{
		Run: jobs.Run{
			Job:            j,
			ID:             best.runID,
			Attempt:        best.attempts,
			ScheduledAt:    best.scheduledAt,
			IdempotencyKey: jobs.IdempotencyKey(j.Name, j.Key, best.runID),
		},
		Token:           best.token,
		LeaseEnd:        best.wake,
		Timeout:         j.Timeout,
		CancelRequested: best.cancelReq,
	}
	if best.ended != 0 {
		c.Ended, c.LastError = best.ended, best.lastError
	}
	return c, true, nil
}

func (s *memStore) byToken(token string) *rec {
	if token == "" {
		return nil
	}
	for _, r := range s.jobs {
		if r.token == token && r.phase == jobs.Running {
			return r
		}
	}
	return nil
}

func (s *memStore) Renew(_ context.Context, token string, lease time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byToken(token)
	if r == nil {
		return jobs.ErrLeaseLost
	}
	r.wake = s.clock.Now().Add(lease)
	if r.cancelReq {
		return jobs.ErrCancelRequested
	}
	return nil
}

func (s *memStore) Begin(_ context.Context, c jobs.Claim) (jobs.Scope, error) {
	return memScope{s: s, token: c.Token}, nil
}

func (s *memStore) Finish(_ context.Context, token string, o jobs.Outcome) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finish(token, o)
}

// finish is Finish with s.mu held.
func (s *memStore) finish(token string, o jobs.Outcome) error {
	r := s.byToken(token)
	if r == nil {
		return jobs.ErrLeaseLost
	}
	now := s.clock.Now()
	kind := o.Kind
	if r.cancelReq {
		kind = jobs.OutcomeCancelled
	}
	if o.Held && (kind == jobs.OutcomeFailed || kind == jobs.OutcomeExpired) {
		r.phase, r.wake, r.token, r.ended = jobs.Queued, now.Add(max(o.After, 0)), "", kind
		if o.Err != "" {
			r.lastError = o.Err
		}
		if kind == jobs.OutcomeExpired {
			r.attempts = 0
		}
		return nil
	}
	if kind != jobs.OutcomeRetry && kind != jobs.OutcomeRequeue {
		r.ended = 0
	}
	end := func(p jobs.Phase) {
		r.phase, r.wake, r.token, r.finished, r.cancelReq = p, time.Time{}, "", now, false
	}
	next := func(at time.Time, lastErr string) {
		r.phase, r.scheduledAt, r.wake, r.attempts, r.runID, r.token, r.lastError, r.finished =
			jobs.Queued, at, at, 0, jobs.NewRunID(), "", lastErr, time.Time{}
	}
	switch kind {
	case jobs.OutcomeDone:
		if !o.Next.IsZero() {
			next(o.Next, "")
		} else {
			r.lastError = ""
			end(jobs.Done)
		}
	case jobs.OutcomeRetry:
		r.phase, r.wake, r.token, r.lastError = jobs.Queued, now.Add(max(o.After, 0)), "", o.Err
	case jobs.OutcomeFailed:
		if !o.Next.IsZero() {
			next(o.Next, o.Err)
		} else {
			r.lastError = o.Err
			end(jobs.Failed)
		}
	case jobs.OutcomeCancelled:
		if o.Err != "" {
			r.lastError = o.Err
		}
		end(jobs.Cancelled)
	case jobs.OutcomeRequeue:
		r.phase, r.wake, r.token = jobs.Queued, now, ""
		if r.ended == 0 {
			r.attempts = max(r.attempts-1, 0)
		}
	case jobs.OutcomeExpired:
		end(jobs.Expired)
	default:
		return jobs.ErrInvalid
	}
	return nil
}

func (s *memStore) RequestCancel(_ context.Context, name, key string) (jobs.CancelResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.jobs[id(name, key)]
	if !ok {
		return 0, jobs.ErrNotFound
	}
	switch r.phase {
	case jobs.Running:
		r.cancelReq = true
		return jobs.CancelRequested, nil
	case jobs.Queued:
		r.phase, r.wake, r.finished = jobs.Cancelled, time.Time{}, s.clock.Now()
	}
	return jobs.CancelledQueued, nil
}

func (s *memStore) Wait(_ context.Context, names []string) (time.Duration, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var earliest time.Time
	for _, r := range s.jobs {
		if !slices.Contains(names, r.job.Name) || (r.phase != jobs.Queued && r.phase != jobs.Running) {
			continue
		}
		if earliest.IsZero() || r.wake.Before(earliest) {
			earliest = r.wake
		}
	}
	if earliest.IsZero() {
		return 0, false, nil
	}
	return max(earliest.Sub(s.clock.Now()), 0), true, nil
}

func (s *memStore) Prune(_ context.Context, before time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for k, r := range s.jobs {
		if r.phase.Finished() && r.finished.Before(before) {
			delete(s.jobs, k)
			n++
		}
	}
	return n, nil
}

func (r *rec) state() jobs.State {
	st := jobs.State{
		Name: r.job.Name, Key: r.job.Key, Phase: r.phase, Schedule: r.job.Schedule,
		ScheduledAt: r.scheduledAt, Attempts: r.attempts, LastError: r.lastError,
		RunID: r.runID, Finished: r.finished,
	}
	if r.phase == jobs.Queued {
		st.AvailableAt = r.wake
	}
	return st
}

type memScope struct {
	s     *memStore
	token string
}

func (m memScope) Context(ctx context.Context) context.Context { return ctx }
func (m memScope) Commit(_ context.Context, o jobs.Outcome) error {
	m.s.mu.Lock()
	defer m.s.mu.Unlock()
	if r := m.s.byToken(m.token); r != nil && r.cancelReq && (o.Kind == jobs.OutcomeFailed || o.Kind == jobs.OutcomeExpired) {
		return jobs.ErrCancelRequested
	}
	return m.s.finish(m.token, o)
}
func (m memScope) Rollback(ctx context.Context, o jobs.Outcome) error {
	if o.Kind == 0 {
		return nil // nothing to discard, and the run stays claimed
	}
	return m.s.Finish(ctx, m.token, o)
}
func (m memScope) Transactional() bool { return false }
