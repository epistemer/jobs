package settings

import (
	"context"
	"testing"
	"time"

	"github.com/epistemer/cfgx"
	"github.com/epistemer/cfgx/cfgxtest"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
)

// M5's done-when: a generated config satisfies jobs.Config.
var _ jobs.Config = (*Serve)(nil)

func TestGenerated(t *testing.T) { cfgxtest.AssertGenerated(t) }

// The defaults are interface §8's, and jobs.New accepts them.
func TestDefaults(t *testing.T) {
	s, err := LoadServe(context.Background(), cfgx.WithEnv(map[string]string{}))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct{ got, want any }{
		"concurrency":       {s.JobsConcurrency(), 1},
		"lease":             {s.JobsLease(), 5 * time.Minute},
		"max_attempts":      {s.JobsMaxAttempts(), 5},
		"retry.max_backoff": {s.JobsRetryMaxBackoff(), time.Hour},
		"poll":              {s.JobsPoll(), 30 * time.Second},
		"shutdown_timeout":  {s.JobsShutdownTimeout(), 30 * time.Second},
		"retention":         {s.JobsRetention(), 720 * time.Hour},
		"schedule.every":    {s.JobsScheduleEvery(), jobs.Anchored},
	} {
		if c.got != c.want {
			t.Errorf("%s = %v; want %v", name, c.got, c.want)
		}
	}
	if _, err := jobs.New(jobstest.NewStore(jobstest.NewClock(time.Now())), s); err != nil {
		t.Errorf("jobs.New refused the defaults: %v", err)
	}
}

// Values outside a key's range are refused when the config loads; the edges
// are accepted; schedule.every takes the three timings by name.
func TestRanges(t *testing.T) {
	load := func(env, v string) error {
		_, err := LoadServe(context.Background(), cfgx.WithEnv(map[string]string{env: v}))
		return err
	}
	for key, c := range map[string]struct{ lo, hi, below, above string }{
		"CONCURRENCY":       {"1", "64", "-1", "65"},
		"LEASE":             {"10s", "", "9s", ""},
		"MAX_ATTEMPTS":      {"1", "20", "-1", "21"},
		"RETRY_MAX_BACKOFF": {"1s", "", "999ms", ""},
		"POLL":              {"1s", "", "999ms", ""},
		"SHUTDOWN_TIMEOUT":  {"1s", "", "999ms", ""},
		"RETENTION":         {"1h", "", "59m", ""},
	} {
		env := "TOY_JOBS_" + key
		for _, v := range []string{c.lo, c.hi} {
			if v != "" {
				if err := load(env, v); err != nil {
					t.Errorf("%s=%s: %v", env, v, err)
				}
			}
		}
		for _, v := range []string{c.below, c.above} {
			if v != "" && load(env, v) == nil {
				t.Errorf("%s=%s was accepted", env, v)
			}
		}
	}
	for text, want := range map[string]jobs.Timing{"anchored": jobs.Anchored, "after_start": jobs.AfterStart, "after_finish": jobs.AfterFinish} {
		s, err := LoadServe(context.Background(), cfgx.WithEnv(map[string]string{"TOY_JOBS_SCHEDULE_EVERY": text}))
		if err != nil || s.JobsScheduleEvery() != want {
			t.Errorf("schedule.every=%s: %v, %v", text, s, err)
		}
	}
	if load("TOY_JOBS_SCHEDULE_EVERY", "hourly") == nil {
		t.Error("schedule.every=hourly was accepted")
	}
}
