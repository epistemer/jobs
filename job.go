package jobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/epistemer/errors"
)

// MaxPayload is the largest Job.Payload, 4 KiB.
const MaxPayload = 4 << 10

// Job is the stored record of one scheduled piece of work.
// Name is [a-zA-Z0-9._:-], 1–64 bytes; Key the same, 1–128 bytes.
type Job struct {
	Name, Key   string
	Schedule    Schedule
	Payload     []byte        // opaque, at most 4 KiB (ErrPayloadTooLarge)
	MaxAttempts int           // attempts of a run, the first included; 0: JobsMaxAttempts()
	Timeout     time.Duration // 0: none; the tasks' context ends at it
	NotAfter    time.Time     // zero: none; an unstarted job past it is Expired
}

// Validate checks a job as Jobs.Schedule does: its name, key, schedule,
// payload, MaxAttempts and Timeout. Stores that take jobs from elsewhere, such
// as pgx.Enqueue, call it (amendment A2).
func (j Job) Validate() error {
	if err := validName(j.Name, 64); err != nil {
		return ErrInvalid.Wrap(fmt.Errorf("name: %w", err))
	}
	if err := validName(j.Key, 128); err != nil {
		return ErrInvalid.Wrap(fmt.Errorf("key: %w", err))
	}
	if err := j.Schedule.valid(); err != nil {
		return ErrInvalid.Wrap(err)
	}
	if len(j.Payload) > MaxPayload {
		return ErrPayloadTooLarge.Wrap(fmt.Errorf("%d bytes, at most %d", len(j.Payload), MaxPayload))
	}
	if j.MaxAttempts < 0 {
		return ErrInvalid.Wrap(fmt.Errorf("MaxAttempts %d", j.MaxAttempts))
	}
	if j.Timeout < 0 {
		return ErrInvalid.Wrap(fmt.Errorf("Timeout %v", j.Timeout))
	}
	return nil
}

func validName(s string, max int) error {
	if len(s) == 0 || len(s) > max {
		return fmt.Errorf("%d bytes, want 1 to %d", len(s), max)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == ':', c == '-':
		default:
			return fmt.Errorf("byte %q at %d is not one of [a-zA-Z0-9._:-]", c, i)
		}
	}
	return nil
}

// Run is what a task gets: one execution of the job's tasks.
type Run struct {
	Job
	ID          string    // 128 bits, hex; made with the run, kept across attempts and takeovers
	Attempt     int       // 1 for the first attempt of this run
	Task        int       // 1-based index of this task within the run
	ScheduledAt time.Time // when this run was due; never changes across attempts
	// IdempotencyKey is "<name>/<key>/<run id>" (§2.2).
	IdempotencyKey string
}

// IdempotencyKey returns "<name>/<key>/<run id>", the key of interface §2.2.
func IdempotencyKey(name, key, runID string) string { return name + "/" + key + "/" + runID }

// NewRunID returns a new run id: 128 random bits in hex. Stores call it for a
// new or moved job and for an Every job's next run (amendment A2).
func NewRunID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return hex.EncodeToString(b[:])
}

// Task is plain Go. On a store with transactions its ctx carries the run's
// transaction (pgx.Tx(ctx)); on any store it ends when the lease is lost, the
// Timeout passes, the job is cancelled or Run's ctx ends.
type Task func(ctx context.Context, r Run) error

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

type retryAfterError struct {
	d   time.Duration
	err error
}

func (e *retryAfterError) Error() string { return e.err.Error() }
func (e *retryAfterError) Unwrap() error { return e.err }

// Permanent marks err so the run stops retrying: the run is Failed at once.
// Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

// RetryAfter marks err so the next attempt waits at least d: the later of d
// and the backoff. RetryAfter(d, nil) is nil.
func RetryAfter(d time.Duration, err error) error {
	if err == nil {
		return nil
	}
	return &retryAfterError{d, err}
}

// IsPermanent reports whether err was marked by Permanent.
func IsPermanent(err error) bool {
	_, ok := errors.AsType[*permanentError](err)
	return ok
}

func retryAfterOf(err error) time.Duration {
	if e, ok := errors.AsType[*retryAfterError](err); ok {
		return e.d
	}
	return 0
}
