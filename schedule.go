package jobs

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

// ScheduleKind is what kind of Schedule a value is.
type ScheduleKind int

// The schedule kinds of v0.1. Cron joins in v0.2.
const (
	KindAt ScheduleKind = iota + 1
	KindEvery
)

// Schedule is a value the store persists. It is sealed: only At and Every
// make one (cron joins in v0.2). The zero Schedule is not valid.
type Schedule struct {
	kind   ScheduleKind
	at     time.Time // KindAt: the time; KindEvery: the first run and anchor (zero: the store's now)
	every  time.Duration
	timing Timing // KindEvery; zero until resolved
}

// At returns a schedule that runs once at t; a time in the past runs at once.
func At(t time.Time) Schedule { return Schedule{kind: KindAt, at: t} }

// Every returns a schedule that runs every d. Its first run is at the
// Schedule call unless Starting says otherwise. d must be positive, else
// Jobs.Schedule returns ErrInvalid.
func Every(d time.Duration, o ...EveryOption) Schedule {
	var c everyConfig
	for _, f := range o {
		if f != nil {
			f(&c)
		}
	}
	return Schedule{kind: KindEvery, at: c.start, every: d, timing: c.timing}
}

type everyConfig struct {
	timing Timing
	start  time.Time
}

// EveryOption changes an Every schedule.
type EveryOption func(*everyConfig)

// Timed overrides jobs.schedule.every for this schedule.
func Timed(t Timing) EveryOption { return func(c *everyConfig) { c.timing = t } }

// Starting sets the first run and the anchor. By default they are the
// Schedule call.
func Starting(t time.Time) EveryOption { return func(c *everyConfig) { c.start = t } }

// Kind returns the schedule's kind; 0 for the zero Schedule.
func (s Schedule) Kind() ScheduleKind { return s.kind }

// At returns, for KindAt, the time; for KindEvery, the first run (the anchor).
// It is zero for an Every schedule whose first run is the store's now and
// which no store has stored yet.
func (s Schedule) At() time.Time { return s.at }

// Interval returns an Every schedule's period; 0 for KindAt.
func (s Schedule) Interval() time.Duration { return s.every }

// Timing returns an Every schedule's timing. It is never zero once the
// schedule went through Jobs.Schedule (interface §8); a store may hold a zero
// one written by pgx.Enqueue, which the runner reads as jobs.schedule.every.
func (s Schedule) Timing() Timing { return s.timing }

// IsZero reports whether s is the zero Schedule.
func (s Schedule) IsZero() bool { return s.kind == 0 }

// Next returns the next run after the one that started at started and
// finished at finished, given the anchor (At()). It is false for KindAt.
// A zero timing is Anchored.
func (s Schedule) Next(anchor, started, finished time.Time) (time.Time, bool) {
	if s.kind != KindEvery || s.every <= 0 {
		return time.Time{}, false
	}
	switch s.timing {
	case AfterStart:
		return started.Add(s.every), true
	case AfterFinish:
		return finished.Add(s.every), true
	default:
		after := finished
		if started.After(after) {
			after = started
		}
		if after.Before(anchor) {
			return anchor, true
		}
		k := after.Sub(anchor)/s.every + 1
		return anchor.Add(k * s.every), true
	}
}

// withTiming returns s with its timing set, when it is an Every schedule.
func (s Schedule) withTiming(t Timing) Schedule {
	if s.kind == KindEvery {
		s.timing = t
	}
	return s
}

func (s Schedule) valid() error {
	switch s.kind {
	case KindAt:
		if s.at.IsZero() {
			return fmt.Errorf("an At schedule needs a time")
		}
	case KindEvery:
		if s.every <= 0 {
			return fmt.Errorf("an Every schedule needs a positive interval, not %v", s.every)
		}
		if s.timing != 0 && !s.timing.valid() {
			return fmt.Errorf("unknown timing %d", int(s.timing))
		}
	default:
		return fmt.Errorf("no schedule")
	}
	return nil
}

// RestoreSchedule rebuilds a schedule a store read back: k and at as Kind and
// At returned them, every and t as Interval and Timing did.
func RestoreSchedule(k ScheduleKind, at time.Time, every time.Duration, t Timing) (Schedule, error) {
	var s Schedule
	switch k {
	case KindAt:
		s = Schedule{kind: KindAt, at: at}
	case KindEvery:
		s = Schedule{kind: KindEvery, at: at, every: every, timing: t}
	default:
		return Schedule{}, ErrInvalid.Wrap(fmt.Errorf("unknown schedule kind %d", int(k)))
	}
	if k == KindEvery && at.IsZero() {
		return Schedule{}, ErrInvalid.Wrap(fmt.Errorf("a stored Every schedule needs its anchor"))
	}
	if err := s.valid(); err != nil {
		return Schedule{}, ErrInvalid.Wrap(err)
	}
	return s, nil
}

// The protobuf fields of a Schedule's binary form. The numbers are permanent.
const (
	fieldKind   = 1 // varint
	fieldSec    = 2 // sint64: at, Unix seconds
	fieldNsec   = 3 // varint: at, nanoseconds within the second
	fieldEvery  = 4 // sint64: nanoseconds
	fieldTiming = 5 // varint
)

// MarshalBinary writes the schedule as protobuf (D9).
func (s Schedule) MarshalBinary() ([]byte, error) {
	if s.kind == 0 {
		return nil, ErrInvalid.Wrap(fmt.Errorf("the zero schedule"))
	}
	var b []byte
	b = protowire.AppendTag(b, fieldKind, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(s.kind))
	if !s.at.IsZero() {
		b = protowire.AppendTag(b, fieldSec, protowire.VarintType)
		b = protowire.AppendVarint(b, protowire.EncodeZigZag(s.at.Unix()))
		b = protowire.AppendTag(b, fieldNsec, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(s.at.Nanosecond()))
	}
	if s.every != 0 {
		b = protowire.AppendTag(b, fieldEvery, protowire.VarintType)
		b = protowire.AppendVarint(b, protowire.EncodeZigZag(int64(s.every)))
	}
	if s.timing != 0 {
		b = protowire.AppendTag(b, fieldTiming, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(s.timing))
	}
	return b, nil
}

// UnmarshalBinary reads what MarshalBinary wrote. Unknown fields are skipped.
func (s *Schedule) UnmarshalBinary(b []byte) error {
	var out Schedule
	var sec, nsec int64
	var hasAt bool
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return ErrInvalid.Wrap(protowire.ParseError(n))
		}
		b = b[n:]
		if typ != protowire.VarintType {
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return ErrInvalid.Wrap(protowire.ParseError(n))
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return ErrInvalid.Wrap(protowire.ParseError(n))
		}
		b = b[n:]
		switch num {
		case fieldKind:
			out.kind = ScheduleKind(v)
		case fieldSec:
			sec, hasAt = protowire.DecodeZigZag(v), true
		case fieldNsec:
			nsec, hasAt = int64(v), true
		case fieldEvery:
			out.every = time.Duration(protowire.DecodeZigZag(v))
		case fieldTiming:
			out.timing = Timing(v)
		}
	}
	if hasAt {
		out.at = time.Unix(sec, nsec).UTC()
	}
	if err := out.valid(); err != nil {
		return ErrInvalid.Wrap(err)
	}
	*s = out
	return nil
}
