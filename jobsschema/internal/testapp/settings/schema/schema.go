// Package schema is a toy app's configuration, to check that what cfgx
// generates from jobsschema's group satisfies jobs.Config.
package schema

import (
	"github.com/epistemer/cfgx/dsl"

	"github.com/epistemer/jobs/jobsschema"
)

// Jobs is jobs' own fragment.
var Jobs = jobsschema.Group()

// App is the toy app.
var App = dsl.App("toy", "A toy app", Jobs)

// Serve runs the toy app.
var Serve = dsl.Command("Serve").Uses(Jobs)
