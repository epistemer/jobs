package jobs

import (
	"log/slog"
	"time"
)

// Recorder receives an Event on every transition, synchronously, outside any
// store transaction; it must not block. WithRecorder is the option.
type Recorder func(Event)

// Event is one transition of a job.
type Event struct {
	Time    time.Time
	Name    string
	Key     string
	RunID   string
	Phase   Phase
	Attempt int
	Task    int    // the task that failed, 0 otherwise
	Reason  string // an error kind ("transient", "permanent", "lease_lost", "timeout", "cancelled", "expired", "shutdown"); never the payload
}

// The reasons an Event carries.
const (
	ReasonTransient = "transient"
	ReasonPermanent = "permanent"
	ReasonLeaseLost = "lease_lost"
	ReasonTimeout   = "timeout"
	ReasonCancelled = "cancelled"
	ReasonExpired   = "expired"
	ReasonShutdown  = "shutdown"
)

// Option changes New.
type Option func(*options)

type options struct {
	recorder Recorder
	logger   *slog.Logger
	clock    Clock
}

// WithRecorder sets the Recorder.
func WithRecorder(r Recorder) Option { return func(o *options) { o.recorder = r } }

// WithLogger sets the logger; nil is slog.Default().
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithClock sets the clock Jobs stamps events and prunes by. Without it Jobs
// uses the store's, when the store has a Now method, else the system's.
func WithClock(c Clock) Option { return func(o *options) { o.clock = c } }
