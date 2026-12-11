// Package hook lets jobstest reach into a *jobs.Jobs without widening jobs'
// exported surface.
package hook

import "context"

// RunTwice is set by package jobs: it runs the due job's tasks twice as two
// attempts of one run, reads effects after each, and finishes the run.
var RunTwice func(j any, ctx context.Context, name, key string, effects func() any) (first, second any, err error)
