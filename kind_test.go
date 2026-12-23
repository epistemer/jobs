package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

var (
	kindRemind = jobs.Declare("kindtest.remind")
	kindClose  = jobs.Declare("kindtest.close")

	// Every character a name may hold, and the longest name.
	kindChars   = jobs.Declare("kindtest:AZaz09._-")
	kindLongest = jobs.Declare(strings.Repeat("k", 64))
)

func TestDeclareAndLookup(t *testing.T) {
	if kindRemind.Name() != "kindtest.remind" || kindRemind.String() != "kindtest.remind" {
		t.Fatalf("Name, String = %q, %q", kindRemind.Name(), kindRemind.String())
	}
	if kindRemind.IsZero() || !(jobs.Kind{}).IsZero() {
		t.Fatal("IsZero wrong")
	}
	k, ok := jobs.LookupKind("kindtest.close")
	if !ok || k != kindClose {
		t.Fatalf("LookupKind = %v, %v; want kindClose", k, ok)
	}
	if _, ok := jobs.LookupKind("kindtest.nothing"); ok {
		t.Fatal("LookupKind found an undeclared name")
	}
	var names []string
	for _, k := range jobs.Kinds() {
		if strings.HasPrefix(k.Name(), "kindtest.") {
			names = append(names, k.Name())
		}
	}
	for _, k := range []jobs.Kind{kindChars, kindLongest} {
		if got, ok := jobs.LookupKind(k.Name()); !ok || got != k {
			t.Errorf("LookupKind(%q) = %v, %v", k.Name(), got, ok)
		}
	}
	if k, ok := jobs.LookupKind(""); ok || !k.IsZero() || k.Name() != "" {
		t.Errorf("LookupKind of no name = %v, %v", k, ok)
	}
	if want := []string{"kindtest.close", "kindtest.remind"}; !slices.Equal(names, want) {
		t.Fatalf("Kinds = %v, want %v (sorted)", names, want)
	}
}

func TestDeclarePanics(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"kindtest.remind", `jobs: Declare("kindtest.remind") twice`},
		{"", `jobs: Declare(""): 0 bytes, want 1 to 64`},
		{"bad name", `jobs: Declare("bad name"): byte ' ' at 3 is not one of [a-zA-Z0-9._:-]`},
		{"a/b", `jobs: Declare("a/b"): byte '/' at 1 is not one of [a-zA-Z0-9._:-]`}, // '/' parts an IdempotencyKey
		{"a\nb", `jobs: Declare("a\nb"): byte '\n' at 1 is not one of [a-zA-Z0-9._:-]`},
		{"caf\u00e9", "jobs: Declare(\"caf\u00e9\"): byte '\u00c3' at 3 is not one of [a-zA-Z0-9._:-]"},
		{strings.Repeat("k", 65), `jobs: Declare("` + strings.Repeat("k", 65) + `"): 65 bytes, want 1 to 64`},
	} {
		func() {
			defer func() {
				if got := recover(); got != tc.want {
					t.Errorf("Declare(%q) panic = %v, want %q", tc.name, got, tc.want)
				}
			}()
			jobs.Declare(tc.name)
		}()
	}
}

func TestHandleKindRunsTheKindsJobs(t *testing.T) {
	ctx := context.Background()
	clock := jobstest.NewClock(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	j, err := jobs.New(jobstest.NewStore(clock), nil)
	if err != nil {
		t.Fatal(err)
	}
	var ran []string
	j.HandleKind(kindRemind, func(_ context.Context, r jobs.Run) error {
		k, _ := jobs.LookupKind(r.Name)
		if k != kindRemind {
			t.Errorf("run's kind = %v, want kindRemind", k)
		}
		ran = append(ran, r.Key)
		return nil
	})
	job := kindRemind.Job("42", jobs.At(clock.Now()))
	job.Payload = []byte("x")
	if err := j.Schedule(ctx, job); err != nil {
		t.Fatal(err)
	}
	if n, err := j.RunDue(ctx); err != nil || n != 1 {
		t.Fatalf("RunDue = %d, %v; want 1, nil", n, err)
	}
	if !slices.Equal(ran, []string{"42"}) {
		t.Fatalf("ran %v, want [42]", ran)
	}
}

func newJobs(t *testing.T) (*jobs.Jobs, *jobstest.Clock) {
	t.Helper()
	clock := jobstest.NewClock(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	j, err := jobs.New(jobstest.NewStore(clock), nil)
	if err != nil {
		t.Fatal(err)
	}
	return j, clock
}

// HandleKind panics on the zero Kind and wherever Handle does; a kind and its
// name are one registration.
func TestHandleKindPanics(t *testing.T) {
	task := func(context.Context, jobs.Run) error { return nil }
	for name, tc := range map[string]struct {
		f    func(j *jobs.Jobs)
		want string
	}{
		"zero":  {func(j *jobs.Jobs) { j.HandleKind(jobs.Kind{}, task) }, "jobs: HandleKind with the zero Kind; declare one with jobs.Declare"},
		"twice": {func(j *jobs.Jobs) { j.HandleKind(kindRemind, task); j.HandleKind(kindRemind, task) }, `jobs: Handle("kindtest.remind") twice`},
		"after its name": {func(j *jobs.Jobs) {
			j.Handle(kindRemind.Name(), task)
			j.HandleKind(kindRemind, task)
		}, `jobs: Handle("kindtest.remind") twice`},
		"before its name": {func(j *jobs.Jobs) {
			j.HandleKind(kindRemind, task)
			j.Handle(kindRemind.Name(), task)
		}, `jobs: Handle("kindtest.remind") twice`},
		"no task":     {func(j *jobs.Jobs) { j.HandleKind(kindRemind, nil) }, `jobs: Handle("kindtest.remind"): task 1 is nil`},
		"second task": {func(j *jobs.Jobs) { j.HandleKind(kindRemind, task, nil) }, `jobs: Handle("kindtest.remind"): task 2 is nil`},
		"after RunDue": {func(j *jobs.Jobs) {
			_, _ = j.RunDue(context.Background())
			j.HandleKind(kindRemind, task)
		}, `jobs: Handle("kindtest.remind") after Run or RunDue began`},
	} {
		j, _ := newJobs(t)
		func() {
			defer func() {
				if got := recover(); got != tc.want {
					t.Errorf("%s: panic = %v, want %q", name, got, tc.want)
				}
			}()
			tc.f(j)
		}()
	}
}

func TestHandleKindRunsEveryTask(t *testing.T) {
	j, clock := newJobs(t)
	var ran []int
	task := func(_ context.Context, r jobs.Run) error { ran = append(ran, r.Task); return nil }
	j.HandleKind(kindRemind, task, task, task)
	if err := j.Schedule(context.Background(), kindRemind.Job("1", jobs.At(clock.Now()))); err != nil {
		t.Fatal(err)
	}
	if n, err := j.RunDue(context.Background()); err != nil || n != 1 || !slices.Equal(ran, []int{1, 2, 3}) {
		t.Fatalf("RunDue = %d, %v; ran tasks %v", n, err, ran)
	}
}

// A kind's jobs are cancelled, read and listed by the kind.
func TestCancelGetListKind(t *testing.T) {
	ctx := context.Background()
	j, clock := newJobs(t)
	at := jobs.At(clock.Now().Add(time.Hour))
	for _, job := range []jobs.Job{kindRemind.Job("1", at), kindRemind.Job("2", at), kindRemind.Job("3", at), kindClose.Job("1", at)} {
		if err := j.Schedule(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.CancelKind(ctx, kindRemind, "2"); err != nil {
		t.Fatal(err)
	}
	if st, err := j.GetKind(ctx, kindRemind, "2"); err != nil || st.Name != kindRemind.Name() || st.Phase != jobs.Cancelled {
		t.Errorf("GetKind = %+v, %v", st, err)
	}
	if st, err := j.GetKind(ctx, kindClose, "1"); err != nil || st.Phase != jobs.Queued {
		t.Errorf("GetKind of another kind's = %+v, %v", st, err)
	}
	if _, err := j.GetKind(ctx, kindClose, "2"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("GetKind of a job there isn't: %v", err)
	}
	if err := j.CancelKind(ctx, kindClose, "2"); !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("CancelKind of a job there isn't: %v", err)
	}
	// list walks every page, one job a page.
	list := func(k jobs.Kind, f jobs.Filter) (keys []string) {
		f.Limit = 1
		for {
			page, next, err := j.ListKind(ctx, k, f)
			if err != nil {
				t.Fatal(err)
			}
			for _, st := range page {
				if st.Name != k.Name() {
					t.Errorf("ListKind(%v) gave a %q", k, st.Name)
				}
				keys = append(keys, st.Key)
			}
			if next == "" {
				return keys
			}
			f.Cursor = next
		}
	}
	if got := list(kindRemind, jobs.Filter{}); !slices.Equal(got, []string{"1", "2", "3"}) {
		t.Errorf("ListKind = %v", got)
	}
	if got := list(kindRemind, jobs.Filter{Name: kindRemind.Name(), Phases: []jobs.Phase{jobs.Queued}}); !slices.Equal(got, []string{"1", "3"}) {
		t.Errorf("ListKind of the queued = %v", got)
	}
	if _, _, err := j.ListKind(ctx, kindRemind, jobs.Filter{Name: kindClose.Name()}); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("ListKind with another kind's name: %v", err)
	}
}

// A Kind that was never set, or that LookupKind didn't find, is an error
// wherever a kind goes, and never every job.
func TestZeroKindIsRefusedEverywhere(t *testing.T) {
	ctx := context.Background()
	j, clock := newJobs(t)
	if err := j.Schedule(ctx, kindRemind.Job("1", jobs.At(clock.Now()))); err != nil {
		t.Fatal(err)
	}
	unknown, _ := jobs.LookupKind("kindtest.remnid")
	for name, k := range map[string]jobs.Kind{"unset": {}, "unknown": unknown} {
		job := k.Job("1", jobs.At(clock.Now()))
		if err := job.Validate(); !errors.Is(err, jobs.ErrInvalid) {
			t.Errorf("%s: Validate: %v", name, err)
		}
		if err := j.Schedule(ctx, job); !errors.Is(err, jobs.ErrInvalid) {
			t.Errorf("%s: Schedule: %v", name, err)
		}
		if page, _, err := j.ListKind(ctx, k, jobs.Filter{}); !errors.Is(err, jobs.ErrInvalid) || page != nil {
			t.Errorf("%s: ListKind = %d jobs, %v", name, len(page), err)
		}
		if err := j.CancelKind(ctx, k, "1"); !errors.Is(err, jobs.ErrInvalid) {
			t.Errorf("%s: CancelKind: %v", name, err)
		}
		if _, err := j.GetKind(ctx, k, "1"); !errors.Is(err, jobs.ErrInvalid) {
			t.Errorf("%s: GetKind: %v", name, err)
		}
	}
}

// noStore has no methods: a call that reaches it panics.
type noStore struct{ jobs.Store }

func TestKindIsCheckedBeforeTheStore(t *testing.T) {
	ctx := context.Background()
	j, err := jobs.New(noStore{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.CancelKind(ctx, jobs.Kind{}, "1"); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("CancelKind: %v", err)
	}
	if _, err := j.GetKind(ctx, jobs.Kind{}, "1"); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("GetKind: %v", err)
	}
	if _, _, err := j.ListKind(ctx, jobs.Kind{}, jobs.Filter{}); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("ListKind: %v", err)
	}
	if _, _, err := j.ListKind(ctx, kindRemind, jobs.Filter{Name: kindClose.Name()}); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("ListKind with another kind's name: %v", err)
	}
}

// A Recorder finds the kind of the job an Event is about.
func TestRecorderLooksUpTheKind(t *testing.T) {
	ctx := context.Background()
	clock := jobstest.NewClock(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	var phases []jobs.Phase
	j, err := jobs.New(jobstest.NewStore(clock), nil, jobs.WithRecorder(func(ev jobs.Event) {
		if k, ok := jobs.LookupKind(ev.Name); !ok || k != kindRemind {
			t.Errorf("the kind of a %v event = %v, %v", ev.Phase, k, ok)
		}
		phases = append(phases, ev.Phase)
	}))
	if err != nil {
		t.Fatal(err)
	}
	j.HandleKind(kindRemind, func(context.Context, jobs.Run) error { return nil })
	if err := j.Schedule(ctx, kindRemind.Job("1", jobs.At(clock.Now()))); err != nil {
		t.Fatal(err)
	}
	if _, err := j.RunDue(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(phases, jobs.Queued) || !slices.Contains(phases, jobs.Done) {
		t.Errorf("events %v", phases)
	}
}

var declared int

// Kinds are looked up while others are declared, and of two Declares of one
// name one panics and leaves the registry usable (run with -race).
func TestKindsConcurrently(t *testing.T) {
	declared++ // names of its own for each run of the test
	var panics atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			name := fmt.Sprintf("concurrent.%d.%d", declared, i/2) // two of each
			func() {
				defer func() {
					if recover() != nil {
						panics.Add(1)
					}
				}()
				jobs.Declare(name)
			}()
			for range 50 {
				if k, ok := jobs.LookupKind(name); !ok || !slices.Contains(jobs.Kinds(), k) {
					t.Errorf("LookupKind(%q) = %v, %v", name, k, ok)
				}
			}
		})
	}
	wg.Wait()
	if n := panics.Load(); n != 4 {
		t.Errorf("%d of 8 Declares panicked, want 4", n)
	}
}
