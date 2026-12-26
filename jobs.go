package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Jobs is the registry, the runner and the app's handle on the store.
type Jobs struct {
	store Store
	cfg   settings
	clock Clock
	log   *slog.Logger
	rec   Recorder

	mu     sync.Mutex
	tasks  map[string][]Task
	names  []string
	failed map[string]whenFailed
	active map[string]context.CancelCauseFunc // name\x00key of the runs in this process

	frozen  atomic.Bool // Handle is refused once Run or RunDue began
	running atomic.Bool
	wake    chan struct{}

	lastPrune time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// New returns a Jobs over s. cfg may be nil, for every default of interface §8.
func New(s Store, cfg Config, opts ...Option) (*Jobs, error) {
	if s == nil {
		return nil, ErrInvalid.Wrap(fmt.Errorf("jobs.New: no store"))
	}
	var o options
	for _, f := range opts {
		if f != nil {
			f(&o)
		}
	}
	if o.clock == nil {
		if c, ok := s.(Clock); ok {
			o.clock = c
		} else {
			o.clock = systemClock{}
		}
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	return &Jobs{
		store:  s,
		cfg:    settings{cfg},
		clock:  o.clock,
		log:    o.logger,
		rec:    o.recorder,
		tasks:  map[string][]Task{},
		failed: map[string]whenFailed{},
		active: map[string]context.CancelCauseFunc{},
		wake:   make(chan struct{}, 1),
	}, nil
}

// Handle registers a job name's tasks, run in order in one run. It panics on a
// duplicate name, an invalid name, no task, or a call after Run or RunDue began.
func (j *Jobs) Handle(name string, task Task, more ...Task) {
	if j.frozen.Load() {
		panic(fmt.Sprintf("jobs: Handle(%q) after Run or RunDue began", name))
	}
	if err := validName(name, 64); err != nil {
		panic(fmt.Sprintf("jobs: Handle(%q): name: %v", name, err))
	}
	tasks := append([]Task{task}, more...)
	for i, t := range tasks {
		if t == nil {
			panic(fmt.Sprintf("jobs: Handle(%q): task %d is nil", name, i+1))
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.tasks[name]; ok {
		panic(fmt.Sprintf("jobs: Handle(%q) twice", name))
	}
	j.tasks[name] = tasks
	j.names = append(j.names, name)
	slices.Sort(j.names)
}

// Schedule creates the job, or moves it when (name, key) exists and is not
// running (ErrRunning if it is). A name with no registered task is allowed: a
// runner that doesn't handle it never claims it. An Every schedule with no
// Timed option takes jobs.schedule.every now, and keeps it.
func (j *Jobs) Schedule(ctx context.Context, job Job) error {
	if err := job.Validate(); err != nil {
		return err
	}
	if job.Schedule.kind == KindEvery && job.Schedule.timing == 0 {
		job.Schedule = job.Schedule.withTiming(j.cfg.every())
	}
	st, err := j.store.Put(ctx, job)
	if err != nil {
		return err
	}
	j.emit(Event{Name: st.Name, Key: st.Key, RunID: st.RunID, Phase: Queued})
	select {
	case j.wake <- struct{}{}:
	default:
	}
	return nil
}

// Cancel withdraws a queued job, or requests the cancellation of a running one
// (its tasks' ctx ends; the outcome is Cancelled and an Every job isn't queued
// again). ErrNotFound if there is no such job.
func (j *Jobs) Cancel(ctx context.Context, name, key string) error {
	res, err := j.store.RequestCancel(ctx, name, key)
	if err != nil {
		return err
	}
	switch res {
	case CancelRequested:
		j.mu.Lock()
		cancel := j.active[name+"\x00"+key]
		j.mu.Unlock()
		if cancel != nil {
			cancel(errCancelled)
		}
	case CancelledQueued:
		if st, err := j.store.Get(ctx, name, key); err == nil && st.Phase == Cancelled {
			j.emit(Event{Name: name, Key: key, RunID: st.RunID, Phase: Cancelled, Reason: ReasonCancelled})
		}
	}
	return nil
}

// Get returns the job's state; ErrNotFound if there is none.
func (j *Jobs) Get(ctx context.Context, name, key string) (State, error) {
	return j.store.Get(ctx, name, key)
}

// List returns a page of jobs in order of name and key, and the cursor of the
// next page ("" after the last).
func (j *Jobs) List(ctx context.Context, f Filter) (page []State, next string, err error) {
	return j.store.List(ctx, f)
}

// Run claims and runs jobs until ctx ends, then waits for the running runs up
// to JobsShutdownTimeout(). ErrAlreadyRunning on a second call.
// ErrShutdownTimeout when a run outlived the wait (its lease frees the job).
func (j *Jobs) Run(ctx context.Context) error {
	if !j.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	j.frozen.Store(true)
	names := j.handled()
	n := j.cfg.concurrency()
	slots := make(chan struct{}, n)
	freed := make(chan struct{}, n)
	var wg sync.WaitGroup
	abandon := make(chan struct{})
	for ctx.Err() == nil {
		storeErr := false
		for len(slots) < cap(slots) && ctx.Err() == nil && len(names) > 0 {
			lease := j.cfg.lease()
			c, ok, err := j.store.Claim(ctx, names, lease)
			if err != nil {
				if ctx.Err() == nil {
					j.log.ErrorContext(ctx, "jobs: claim", "err", err)
				}
				storeErr = true
				break
			}
			if !ok {
				break
			}
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				j.execute(ctx, c, lease, abandon)
				<-slots
				select {
				case freed <- struct{}{}:
				default:
				}
			}()
		}
		j.maybePrune(ctx)
		sleep := j.cfg.poll()
		if len(slots) < cap(slots) && len(names) > 0 && !storeErr {
			if d, ok, err := j.store.Wait(ctx, names); err != nil {
				if ctx.Err() == nil {
					j.log.ErrorContext(ctx, "jobs: wait", "err", err)
				}
				storeErr = true
			} else if ok && d < sleep {
				sleep = d
			}
		}
		if storeErr {
			sleep = min(sleep, time.Second)
		}
		sleep = max(sleep, 5*time.Millisecond)
		t := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
		case <-j.wake:
		case <-freed:
		case <-t.C:
		}
		t.Stop()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	t := time.NewTimer(j.cfg.shutdownTimeout())
	defer t.Stop()
	select {
	case <-done:
		return nil
	case <-t.C:
		close(abandon) // the runs still going stop renewing their leases
		return ErrShutdownTimeout
	}
}

// RunDue runs every job that is due now, then returns how many runs it made.
// For tests and one-shot commands; it never sleeps.
func (j *Jobs) RunDue(ctx context.Context) (int, error) {
	j.frozen.Store(true)
	names := j.handled()
	if len(names) == 0 {
		return 0, nil
	}
	n := 0
	for {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		lease := j.cfg.lease()
		c, ok, err := j.store.Claim(ctx, names, lease)
		if err != nil {
			return n, err
		}
		if !ok {
			return n, nil
		}
		if j.execute(ctx, c, lease, nil) {
			n++
		}
	}
}

func (j *Jobs) handled() []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	return slices.Clone(j.names)
}

func (j *Jobs) tasksOf(name string) []Task {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.tasks[name]
}

// maybePrune deletes jobs finished longer than jobs.retention ago, once an hour.
func (j *Jobs) maybePrune(ctx context.Context) {
	now := j.clock.Now()
	if !j.lastPrune.IsZero() && now.Sub(j.lastPrune) < time.Hour {
		return
	}
	j.lastPrune = now
	n, err := j.store.Prune(ctx, now.Add(-j.cfg.retention()))
	switch {
	case err != nil && ctx.Err() == nil:
		j.log.ErrorContext(ctx, "jobs: prune", "err", err)
	case n > 0:
		j.log.InfoContext(ctx, "jobs: pruned finished jobs", "count", n)
	}
}

func (j *Jobs) emit(e Event) {
	if e.Time.IsZero() {
		e.Time = j.clock.Now()
	}
	if j.rec != nil {
		j.rec(e)
	}
}
