package jobs

import (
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
//	err = j.Cancel(ctx, RemindInvoice.Name(), "42")
type Kind struct{ name string }

var kinds struct {
	sync.Mutex
	byName map[string]Kind
}

// Declare returns the Kind named name. It panics on a name that isn't
// [a-zA-Z0-9._:-], 1–64 bytes, or that another Declare in the process
// already took.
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
	kinds.Lock()
	defer kinds.Unlock()
	out := make([]Kind, 0, len(kinds.byName))
	for _, k := range kinds.byName {
		out = append(out, k)
	}
	slices.SortFunc(out, func(a, b Kind) int { return strings.Compare(a.name, b.name) })
	return out
}

// LookupKind returns the declared kind named name, such as a Run's or an
// Event's Name, and whether there is one.
func LookupKind(name string) (Kind, bool) {
	kinds.Lock()
	defer kinds.Unlock()
	k, ok := kinds.byName[name]
	return k, ok
}

// Name returns the kind's job name: Job.Name, Run.Name and Event.Name of its
// jobs.
func (k Kind) Name() string { return k.name }

// String returns the kind's name.
func (k Kind) String() string { return k.name }

// IsZero reports whether k is the zero Kind, which no Declare returns.
func (k Kind) IsZero() bool { return k.name == "" }

// Job returns a job of this kind with key and schedule; set its other fields
// before passing it to Schedule.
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
