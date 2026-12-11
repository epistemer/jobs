# jobs

Background jobs for apps built on neozp: work that runs on a schedule or later than the request that asked for it, without running twice.

Part of [neozp](https://github.com/epistemer/neozp). Module path
`github.com/epistemer/jobs`. v0.1 is in release candidates:
the core with its runner (`jobs`), a test kit (`jobs/jobstest`), the store
conformance suite (`jobs/storetest`), the PostgreSQL store (`jobs/pgx`) and
the cfgx settings (`jobs/jobsschema`). Start with the
[guide](docs/guide.md); the contract is [docs/interface.md](docs/interface.md)
and the plan [docs/roadmap.md](docs/roadmap.md).
