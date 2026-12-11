package jobs

import "time"

// Config is jobs' settings, the getters jobsschema's group generates
// (interface §8). A value that is zero or negative is the default.
type Config interface {
	JobsConcurrency() int // read once, when Run starts
	JobsLease() time.Duration
	JobsMaxAttempts() int // a Job with MaxAttempts 0 takes it
	JobsRetryMaxBackoff() time.Duration
	JobsPoll() time.Duration
	JobsShutdownTimeout() time.Duration
	JobsRetention() time.Duration
	JobsScheduleEvery() Timing // an Every schedule with no Timed option takes it
}

// The defaults of interface §8.
const (
	DefaultConcurrency     = 1
	DefaultLease           = 5 * time.Minute
	DefaultMaxAttempts     = 5
	DefaultRetryMaxBackoff = time.Hour
	DefaultPoll            = 30 * time.Second
	DefaultShutdownTimeout = 30 * time.Second
	DefaultRetention       = 720 * time.Hour
	DefaultScheduleEvery   = Anchored
)

// settings reads a Config, nil included, with interface §8's defaults.
type settings struct{ c Config }

func (s settings) concurrency() int {
	if s.c != nil {
		if v := s.c.JobsConcurrency(); v > 0 {
			return min(v, 64)
		}
	}
	return DefaultConcurrency
}

func pos[T int | time.Duration](c Config, get func(Config) T, def T) T {
	if c != nil {
		if v := get(c); v > 0 {
			return v
		}
	}
	return def
}

func (s settings) lease() time.Duration {
	return max(pos(s.c, Config.JobsLease, DefaultLease), 3*time.Millisecond)
}
func (s settings) maxAttempts() int { return pos(s.c, Config.JobsMaxAttempts, DefaultMaxAttempts) }
func (s settings) maxBackoff() time.Duration {
	return pos(s.c, Config.JobsRetryMaxBackoff, DefaultRetryMaxBackoff)
}
func (s settings) poll() time.Duration { return pos(s.c, Config.JobsPoll, DefaultPoll) }
func (s settings) shutdownTimeout() time.Duration {
	return pos(s.c, Config.JobsShutdownTimeout, DefaultShutdownTimeout)
}
func (s settings) retention() time.Duration {
	return pos(s.c, Config.JobsRetention, DefaultRetention)
}
func (s settings) every() Timing {
	if s.c != nil {
		if t := s.c.JobsScheduleEvery(); t.valid() {
			return t
		}
	}
	return DefaultScheduleEvery
}
