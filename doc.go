// Package jobs runs background work for apps built on neozp: work that runs
// on a schedule, or later than the request that asked for it, at least once
// and never twice at the same time.
//
// A task is a plain Go func registered by name with Handle. A job is the
// stored record naming which tasks to run, when, and with what payload. A run
// is one execution of a job's tasks; a phase is where a job is.
//
//	j, err := jobs.New(store, settings)
//	j.Handle("invoice.remind", remind)
//	err = j.Schedule(ctx, jobs.Job{Name: "invoice.remind", Key: "42", Schedule: jobs.At(due)})
//	go j.Run(ctx)
//
// Delivery is at least once: a crash, a lost lease or an error runs a run
// again, and Run.IdempotencyKey is the same for every attempt of one run, so
// an effect outside the app's database can be made once. On a store with
// transactions (jobs/pgx) a run's tasks share one transaction, which commits
// together with the run's outcome.
//
// The contract is docs/interface.md in the repository.
package jobs
