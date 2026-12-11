// Package jobsschema declares jobs' settings for a cfgx app, so every app
// declares them the same way (interface §8):
//
//	var Jobs = jobsschema.Group()
//	var Serve = dsl.Command("Serve").Uses(Jobs /* , … */)
//
// The generated *settings.Serve then satisfies jobs.Config. The group is
// pinned with GoName("Jobs"), and no key name holds an initialism, so the
// getter names don't depend on the app's Initialisms.
//
// It is a nested module so the root module never imports cfgx.
package jobsschema

import (
	"time"

	"github.com/epistemer/cfgx/dsl"

	"github.com/epistemer/jobs"
)

// Group returns the cfgx group jobs: its keys, defaults and ranges.
func Group() *dsl.GroupDef {
	return dsl.Group("jobs", "Background jobs",
		dsl.Int("concurrency", "Jobs a process runs at once; read when the runner starts").Default(jobs.DefaultConcurrency).Range(1, 64),
		dsl.Duration("lease", "How long a claimed job is held before another process may take it over").Default(jobs.DefaultLease).Min(10*time.Second),
		dsl.Int("max_attempts", "Attempts of a run before it fails, for a job that sets none").Default(jobs.DefaultMaxAttempts).Range(1, 20),
		dsl.Group("retry", "Retries",
			dsl.Duration("max_backoff", "Longest wait between two attempts").Default(jobs.DefaultRetryMaxBackoff).Min(time.Second),
		),
		dsl.Duration("poll", "Longest a runner waits before it looks for due jobs again").Default(jobs.DefaultPoll).Min(time.Second),
		dsl.Duration("shutdown_timeout", "How long shutdown waits for running jobs").Default(jobs.DefaultShutdownTimeout).Min(time.Second),
		dsl.Duration("retention", "How long a finished job is kept before it is pruned").Default(jobs.DefaultRetention).Min(time.Hour),
		dsl.Group("schedule", "Schedules",
			dsl.Enum("every", "When the next run of an Every job is due, for one that sets no timing; read when it is scheduled",
				jobs.Anchored, jobs.AfterStart, jobs.AfterFinish).Default(jobs.Anchored),
		),
	).GoName("Jobs")
}
