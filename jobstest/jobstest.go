package jobstest

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/internal/hook"
)

// RunDue runs every job that is due now and returns how many runs it made.
// It fails the test on error.
func RunDue(t testing.TB, j *jobs.Jobs) int {
	t.Helper()
	n, err := j.RunDue(context.Background())
	if err != nil {
		t.Fatalf("jobs: RunDue: %v", err)
	}
	return n
}

func get(t testing.TB, j *jobs.Jobs, name, key string) (jobs.State, bool) {
	t.Helper()
	st, err := j.Get(context.Background(), name, key)
	if err != nil {
		t.Errorf("jobs: %s/%s: %v", name, key, err)
		return st, false
	}
	return st, true
}

// AssertRan checks that the job ran: it is Done, or an Every job Queued again
// after a run that succeeded.
func AssertRan(t testing.TB, j *jobs.Jobs, name, key string) {
	t.Helper()
	st, ok := get(t, j, name, key)
	if !ok {
		return
	}
	switch {
	case st.Phase == jobs.Done:
	case st.Schedule.Kind() == jobs.KindEvery && st.Phase == jobs.Queued && st.LastError == "" &&
		st.ScheduledAt.After(st.Schedule.At()):
	default:
		t.Errorf("jobs: %s/%s did not run: phase %s, scheduled at %v, last error %q", name, key, st.Phase, st.ScheduledAt, st.LastError)
	}
}

// AssertFailed checks that the job's run failed for good with an error
// containing contains: it is Failed, or an Every job queued for its next tick
// with that LastError.
func AssertFailed(t testing.TB, j *jobs.Jobs, name, key string, contains string) {
	t.Helper()
	st, ok := get(t, j, name, key)
	if !ok {
		return
	}
	failed := st.Phase == jobs.Failed || (st.Schedule.Kind() == jobs.KindEvery && st.Phase == jobs.Queued && st.Attempts == 0 && st.LastError != "")
	if !failed || !strings.Contains(st.LastError, contains) {
		t.Errorf("jobs: %s/%s: phase %s, last error %q; want failed with %q", name, key, st.Phase, st.LastError, contains)
	}
}

// AssertPhase checks the job's phase.
func AssertPhase(t testing.TB, j *jobs.Jobs, name, key string, want jobs.Phase) {
	t.Helper()
	st, ok := get(t, j, name, key)
	if ok && st.Phase != want {
		t.Errorf("jobs: %s/%s: phase %s, want %s (last error %q)", name, key, st.Phase, want, st.LastError)
	}
}

// RunTwice runs the job's tasks twice (a second attempt of the same run, as
// after a crash) and reports a difference between the two effects fn reads.
// The job must be due. Both attempts share one scope, which commits after
// the second, so effects reads what a task did outside the store's
// transaction.
func RunTwice(t testing.TB, j *jobs.Jobs, name, key string, effects func() any) {
	t.Helper()
	first, second, err := hook.RunTwice(j, context.Background(), name, key, effects)
	if err != nil {
		t.Fatalf("jobs: RunTwice %s/%s: %v", name, key, err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Errorf("jobs: %s/%s is not idempotent: after one attempt %#v, after two %#v", name, key, first, second)
	}
}

// Recorder collects Events. Pass its Record method to jobs.WithRecorder.
type Recorder struct {
	mu     sync.Mutex
	events []jobs.Event
}

// Record appends e.
func (r *Recorder) Record(e jobs.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// Events returns the events so far.
func (r *Recorder) Events() []jobs.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]jobs.Event(nil), r.events...)
}
