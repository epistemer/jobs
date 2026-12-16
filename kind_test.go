package jobs_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

var (
	kindRemind = jobs.Declare("kindtest.remind")
	kindClose  = jobs.Declare("kindtest.close")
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
	if want := []string{"kindtest.close", "kindtest.remind"}; !slices.Equal(names, want) {
		t.Fatalf("Kinds = %v, want %v (sorted)", names, want)
	}
}

func TestDeclarePanics(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"kindtest.remind", `jobs: Declare("kindtest.remind") twice`},
		{"", `jobs: Declare(""): 0 bytes, want 1 to 64`},
		{"bad name", `jobs: Declare("bad name"): byte ' ' at 3 is not one of [a-zA-Z0-9._:-]`},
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

func TestHandleKindZeroPanics(t *testing.T) {
	j, err := jobs.New(jobstest.NewStore(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if got := recover(); got != "jobs: HandleKind with the zero Kind; declare one with jobs.Declare" {
			t.Errorf("panic = %v", got)
		}
	}()
	j.HandleKind(jobs.Kind{}, func(context.Context, jobs.Run) error { return nil })
}

func TestZeroKindJobIsInvalid(t *testing.T) {
	if err := (jobs.Kind{}).Job("1", jobs.At(time.Now())).Validate(); err == nil {
		t.Fatal("a zero Kind's job validated")
	}
}
