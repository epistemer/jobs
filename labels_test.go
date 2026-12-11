package jobs_test

import (
	"strings"
	"testing"

	"github.com/epistemer/errors"
	"github.com/epistemer/i18n"
	"github.com/epistemer/i18n/i18ntest"

	"github.com/epistemer/jobs"
)

// M1's done-when: labels and errors pass i18ntest.
func TestLabelsAndErrors(t *testing.T) {
	tr := i18ntest.New(t, i18n.Locale{Code: "en", NativeName: "English"})
	ctx := i18ntest.Context(t, tr, "en")
	for p, want := range map[jobs.Phase]string{
		jobs.Queued: "Queued", jobs.Running: "Running", jobs.Done: "Done",
		jobs.Failed: "Failed", jobs.Cancelled: "Cancelled", jobs.Expired: "Expired",
	} {
		if got := jobs.PhaseLabel(p).T(ctx); got != want {
			t.Errorf("PhaseLabel(%s) = %q, want %q", p, got, want)
		}
		if k := jobs.PhaseLabel(p).(i18n.Ker).K(); k != "jobs.phase."+p.String() {
			t.Errorf("key %q", k)
		}
		if back, ok := jobs.ParsePhase(p.String()); !ok || back != p {
			t.Errorf("ParsePhase(%q)", p.String())
		}
		if p.Finished() != (p >= jobs.Done) {
			t.Errorf("%s.Finished()", p)
		}
	}
	if jobs.Phase(0).String() != "" || jobs.PhaseLabel(0).T(ctx) != "" {
		t.Error("the zero phase")
	}
	for _, c := range []struct {
		err  error
		key  string
		kind errors.Kind
	}{
		{jobs.ErrNotFound, "errors.jobs.not_found", errors.NotFound},
		{jobs.ErrRunning, "errors.jobs.running", errors.Conflict},
		{jobs.ErrInvalid, "errors.jobs.invalid", errors.Invalid},
		{jobs.ErrPayloadTooLarge, "errors.jobs.payload_too_large", errors.Invalid},
		{jobs.ErrLeaseLost, "errors.jobs.lease_lost", errors.Conflict},
		{jobs.ErrAlreadyRunning, "errors.jobs.already_running", errors.Conflict},
		{jobs.ErrShutdownTimeout, "errors.jobs.shutdown_timeout", errors.Unavailable},
		{jobs.ErrSchema, "errors.jobs.schema", errors.Unavailable},
		{jobs.ErrCancelRequested, "errors.jobs.cancel_requested", errors.Conflict},
	} {
		if k := errors.Public(c.err).K(); k != c.key {
			t.Errorf("%v: key %q", c.err, k)
		}
		if errors.KindOf(c.err) != c.kind {
			t.Errorf("%v: kind %v", c.err, errors.KindOf(c.err))
		}
		if got := errors.T(ctx, c.err); got != c.err.Error() || got == "" {
			t.Errorf("%v: T = %q", c.err, got)
		}
	}
	// A wrapped ErrInvalid shows its own text, and the detail only in logs.
	err := jobs.Job{Name: "bad name", Key: "k", Schedule: jobs.At(t0)}.Validate()
	if !errors.Is(err, jobs.ErrInvalid) || errors.T(ctx, err) != "job is not valid" || !strings.Contains(err.Error(), "name") {
		t.Errorf("Validate: %v / %q", err, errors.T(ctx, err))
	}
}
