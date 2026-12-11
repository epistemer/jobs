package jobs

import "github.com/epistemer/errors"

// The errors of interface §9. Their keys are permanent.
var (
	ErrNotFound        = errors.Key("errors.jobs.not_found", "job not found", errors.NotFound)
	ErrRunning         = errors.Key("errors.jobs.running", "job is running", errors.Conflict)
	ErrInvalid         = errors.Key("errors.jobs.invalid", "job is not valid", errors.Invalid)
	ErrPayloadTooLarge = errors.Key("errors.jobs.payload_too_large", "job payload is too large", errors.Invalid)
	ErrLeaseLost       = errors.Key("errors.jobs.lease_lost", "job lease was lost", errors.Conflict)
	ErrAlreadyRunning  = errors.Key("errors.jobs.already_running", "job runner is already running", errors.Conflict)
	ErrShutdownTimeout = errors.Key("errors.jobs.shutdown_timeout", "a job did not stop in time", errors.Unavailable)
	ErrSchema          = errors.Key("errors.jobs.schema", "job store schema is missing or too old", errors.Unavailable)

	// ErrCancelRequested is Store.Renew's answer when someone asked to cancel
	// the running job: the lease is renewed, and the runner ends the tasks'
	// context (amendment A1).
	ErrCancelRequested = errors.Key("errors.jobs.cancel_requested", "job cancellation was requested", errors.Conflict)
)
