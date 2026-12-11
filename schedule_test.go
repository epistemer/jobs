package jobs_test

import (
	"errors"
	"testing"
	"time"

	"github.com/epistemer/jobs"
)

var t0 = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

func TestScheduleAccessors(t *testing.T) {
	a := jobs.At(t0)
	if a.Kind() != jobs.KindAt || !a.At().Equal(t0) || a.Interval() != 0 || a.IsZero() {
		t.Errorf("At: %v %v %v", a.Kind(), a.At(), a.Interval())
	}
	if _, ok := a.Next(t0, t0, t0); ok {
		t.Error("an At schedule has a next run")
	}
	e := jobs.Every(time.Hour, jobs.Timed(jobs.AfterFinish), jobs.Starting(t0))
	if e.Kind() != jobs.KindEvery || !e.At().Equal(t0) || e.Interval() != time.Hour || e.Timing() != jobs.AfterFinish {
		t.Errorf("Every: %v %v %v %v", e.Kind(), e.At(), e.Interval(), e.Timing())
	}
	if !(jobs.Schedule{}).IsZero() || jobs.Every(time.Minute).Timing() != 0 || !jobs.Every(time.Minute).At().IsZero() {
		t.Error("defaults")
	}
}

func TestNext(t *testing.T) {
	h := time.Hour
	for _, c := range []struct {
		timing            jobs.Timing
		started, finished time.Duration // after t0
		want              time.Duration
	}{
		{jobs.Anchored, 0, time.Minute, h},
		{jobs.Anchored, 5*h + 30*time.Minute, 5*h + 31*time.Minute, 6 * h}, // no catch-up
		{jobs.Anchored, h, h, 2 * h},                                       // a run exactly on the grid
		{jobs.Anchored, 50 * time.Minute, 70 * time.Minute, 2 * h},         // a run that crosses a tick
		{0, 0, time.Minute, h},                                             // zero is Anchored
		{jobs.AfterStart, 10 * time.Minute, 20 * time.Minute, 70 * time.Minute},
		{jobs.AfterFinish, 10 * time.Minute, 20 * time.Minute, 80 * time.Minute},
	} {
		s, err := jobs.RestoreSchedule(jobs.KindEvery, t0, h, c.timing)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := s.Next(t0, t0.Add(c.started), t0.Add(c.finished))
		if !ok || !got.Equal(t0.Add(c.want)) {
			t.Errorf("%v from %v–%v: %v, want %v", c.timing, c.started, c.finished, got.Sub(t0), c.want)
		}
	}
	// Before the anchor, the next run is the anchor.
	s := jobs.Every(h, jobs.Starting(t0))
	if got, _ := s.Next(t0, t0.Add(-h), t0.Add(-h)); !got.Equal(t0) {
		t.Errorf("before the anchor: %v", got)
	}
}

func TestScheduleBinary(t *testing.T) {
	for _, s := range []jobs.Schedule{
		jobs.At(t0.Add(123456789 * time.Nanosecond)),
		jobs.At(time.Date(1960, 1, 1, 0, 0, 0, 5, time.UTC)),
		jobs.Every(90*time.Second, jobs.Timed(jobs.AfterStart), jobs.Starting(t0)),
		jobs.Every(time.Hour),
	} {
		b, err := s.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var got jobs.Schedule
		if err := got.UnmarshalBinary(b); err != nil {
			t.Fatal(err)
		}
		if got.Kind() != s.Kind() || !got.At().Equal(s.At()) || got.Interval() != s.Interval() || got.Timing() != s.Timing() {
			t.Errorf("round trip of %+v: %+v", s, got)
		}
	}
	if _, err := (jobs.Schedule{}).MarshalBinary(); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("zero schedule: %v", err)
	}
	var s jobs.Schedule
	if err := s.UnmarshalBinary([]byte{0x08}); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("truncated: %v", err)
	}
	if err := s.UnmarshalBinary(nil); !errors.Is(err, jobs.ErrInvalid) {
		t.Errorf("empty: %v", err)
	}
	// Unknown fields are skipped: field 9, length-delimited.
	b, _ := jobs.At(t0).MarshalBinary()
	if err := s.UnmarshalBinary(append(b, 0x4a, 0x01, 0x00)); err != nil || !s.At().Equal(t0) {
		t.Errorf("unknown field: %v", err)
	}
}

func TestRestoreSchedule(t *testing.T) {
	for _, c := range []struct {
		k     jobs.ScheduleKind
		at    time.Time
		every time.Duration
		tm    jobs.Timing
	}{
		{0, t0, 0, 0},
		{jobs.KindAt, time.Time{}, 0, 0},
		{jobs.KindEvery, t0, 0, jobs.Anchored},
		{jobs.KindEvery, time.Time{}, time.Hour, jobs.Anchored},
		{jobs.KindEvery, t0, time.Hour, 9},
	} {
		if _, err := jobs.RestoreSchedule(c.k, c.at, c.every, c.tm); !errors.Is(err, jobs.ErrInvalid) {
			t.Errorf("%+v: %v", c, err)
		}
	}
}

func TestTimingText(t *testing.T) {
	for _, tm := range []jobs.Timing{jobs.Anchored, jobs.AfterStart, jobs.AfterFinish} {
		b, err := tm.MarshalText()
		if err != nil || string(b) != tm.String() {
			t.Fatalf("%v: %s %v", tm, b, err)
		}
		var got jobs.Timing
		if err := got.UnmarshalText(b); err != nil || got != tm {
			t.Errorf("%s: %v %v", b, got, err)
		}
	}
	var tm jobs.Timing
	if err := tm.UnmarshalText([]byte("hourly")); err == nil {
		t.Error("an unknown timing was read")
	}
	if _, err := jobs.Timing(0).MarshalText(); err == nil {
		t.Error("the zero timing was written")
	}
}
