// Package jobstest helps test apps and packages built on jobs: a clock a test
// moves, an in-memory Store, RunDue, assertions and RunTwice (interface §7).
package jobstest

import (
	"sync"
	"time"
)

// Clock is a Clock a test moves. A pgx store built WithTestClock follows it
// through jobs_clock once the test passes it to the store's Follow.
type Clock struct {
	mu       sync.Mutex
	now      time.Time
	watchers []func(time.Time)
}

// NewClock returns a clock at start.
func NewClock(start time.Time) *Clock { return &Clock{now: start} }

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now, ws := c.now, append([]func(time.Time){}, c.watchers...)
	c.mu.Unlock()
	for _, w := range ws {
		w(now)
	}
}

// Watch calls f with the clock's time now and after every Advance, so a store
// whose clock lives elsewhere (a database) can follow it (amendment A4).
func (c *Clock) Watch(f func(now time.Time)) {
	c.mu.Lock()
	c.watchers = append(c.watchers, f)
	now := c.now
	c.mu.Unlock()
	f(now)
}
