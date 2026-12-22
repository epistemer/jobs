package jobs

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
)

// A Kind is a job name declared once, at package level, so the code that
// handles, schedules, cancels and looks up its jobs names it by a Go value:
// a misspelt kind doesn't compile, and Kinds lists every kind the binary
// declares (amendment A7).
//
//	var RemindInvoice = jobs.Declare("invoice.remind")
//
//	j.HandleKind(RemindInvoice, remind)
//	err = j.Schedule(ctx, RemindInvoice.Job("42", jobs.At(due)))
//	err = j.CancelKind(ctx, RemindInvoice, "42")
//
// A kind and a string name share one namespace: Handle("invoice.remind")
// handles RemindInvoice's jobs. Kinds and LookupKind know only declared
// names, and only this process's: apps that share one table keep their names
// apart themselves, with a prefix each, say.
type Kind struct{ name string }

var kinds struct {
	sync.RWMutex
	byName map[string]Kind
}

// Declare returns the Kind named name. It panics on a name that isn't
// [a-zA-Z0-9._:-], 1–64 bytes, or that another Declare in the process
// already took: call it once for each kind, in a package-level var, in tests
// too, or a second run of the test in one process (go test -count=2) panics.
func Declare(name string) Kind {
	if err := validName(name, 64); err != nil {
		panic(fmt.Sprintf("jobs: Declare(%q): %v", name, err))
	}
	kinds.Lock()
	defer kinds.Unlock()
	if _, ok := kinds.byName[name]; ok {
		panic(fmt.Sprintf("jobs: Declare(%q) twice", name))
	}
	if kinds.byName == nil {
		kinds.byName = map[string]Kind{}
	}
	k := Kind{name: name}
	kinds.byName[name] = k
	return k
}

// Kinds returns the kinds the process declared, sorted by name.
func Kinds() []Kind {
	kinds.RLock()
	out := make([]Kind, 0, len(kinds.byName))
	for _, k := range kinds.byName {
		out = append(out, k)
	}
	kinds.RUnlock()
	slices.SortFunc(out, func(a, b Kind) int { return strings.Compare(a.name, b.name) })
	return out
}

// LookupKind returns the declared kind named name, such as a Run's or an
// Event's Name, and whether there is one. The zero Kind it returns for a name
// not declared is refused by every method of Jobs that takes a Kind.
func LookupKind(name string) (Kind, bool) {
	kinds.RLock()
	defer kinds.RUnlock()
	k, ok := kinds.byName[name]
	return k, ok
}

// Name returns the kind's job name: Job.Name, Run.Name and Event.Name of its
// jobs. The zero Kind's is "", which Filter.Name reads as every job: list a
// kind's jobs with ListKind, which refuses the zero Kind.
func (k Kind) Name() string { return k.name }

// String returns the kind's name.
func (k Kind) String() string { return k.name }

// IsZero reports whether k is the zero Kind, which no Declare returns.
func (k Kind) IsZero() bool { return k.name == "" }

// Job returns a job of this kind with key and schedule; set its other fields
// before passing it to Schedule, which refuses the zero Kind's (ErrInvalid),
// as Job.Validate and pgx.Enqueue do.
func (k Kind) Job(key string, s Schedule) Job {
	return Job{Name: k.name, Key: key, Schedule: s}
}

// HandleKind is Handle for a declared kind. It panics on the zero Kind, and
// as Handle does.
func (j *Jobs) HandleKind(k Kind, task Task, more ...Task) {
	if k.IsZero() {
		panic("jobs: HandleKind with the zero Kind; declare one with jobs.Declare")
	}
	j.Handle(k.name, task, more...)
}

// CancelKind is Cancel for a job of a declared kind; ErrInvalid for the zero
// Kind.
func (j *Jobs) CancelKind(ctx context.Context, k Kind, key string) error {
	if err := k.valid(); err != nil {
		return err
	}
	return j.Cancel(ctx, k.name, key)
}

// GetKind is Get for a job of a declared kind; ErrInvalid for the zero Kind.
func (j *Jobs) GetKind(ctx context.Context, k Kind, key string) (State, error) {
	if err := k.valid(); err != nil {
		return State{}, err
	}
	return j.Get(ctx, k.name, key)
}

// ListKind is List for the jobs of one declared kind: f's Phases, Limit and
// Cursor apply, and its Name is left empty. ErrInvalid for the zero Kind,
// such as an unset one or LookupKind's for a name not declared, so a mistake
// never lists every job, and for an f whose Name is another's.
func (j *Jobs) ListKind(ctx context.Context, k Kind, f Filter) (page []State, next string, err error) {
	if err := k.valid(); err != nil {
		return nil, "", err
	}
	if f.Name != "" && f.Name != k.name {
		return nil, "", ErrInvalid.Wrap(fmt.Errorf("ListKind(%q) with a filter for %q", k.name, f.Name))
	}
	f.Name = k.name
	return j.List(ctx, f)
}

func (k Kind) valid() error {
	if k.IsZero() {
		return ErrInvalid.Wrap(fmt.Errorf("the zero Kind; declare one with jobs.Declare"))
	}
	return nil
}
