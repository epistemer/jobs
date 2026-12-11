package jobstest_test

import (
	"testing"

	"github.com/epistemer/jobs"
	"github.com/epistemer/jobs/jobstest"
	"github.com/epistemer/jobs/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T, c *jobstest.Clock) jobs.Store { return jobstest.NewStore(c) })
}
