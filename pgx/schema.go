package pgx

import "embed"

// SchemaVersion is the version of Schema, written as the jobs table's
// comment; New refuses a database whose schema is missing or older.
const SchemaVersion = 1

// Schema is the SQL the store needs: table jobs, table jobs_clock, function
// jobs_now() and the indexes. The caller applies it, or the files of
// Migrations, with its own migration tool (neozp D12 R3).
const Schema = `-- epistemer/jobs/pgx schema 1.

-- The store's clock. Production reads the database's time; a test built
-- WithTestClock moves it through the one row of jobs_clock.
CREATE TABLE jobs_clock (skew interval NOT NULL DEFAULT '0');
INSERT INTO jobs_clock (skew) VALUES ('0');

CREATE FUNCTION jobs_now() RETURNS timestamptz
LANGUAGE sql STABLE AS $$
    SELECT statement_timestamp() + COALESCE((SELECT skew FROM jobs_clock LIMIT 1), '0')
$$;

-- One row a job. wake_at is when a queued job is available, or when a
-- running one's lease ends; NULL once finished. One partial index serves
-- Claim and Wait.
CREATE TABLE jobs (
    name             text COLLATE "C" NOT NULL,
    key              text COLLATE "C" NOT NULL,
    phase            text        NOT NULL CHECK (phase IN ('queued', 'running', 'done', 'failed', 'cancelled', 'expired')),
    sched_kind       smallint    NOT NULL,
    sched_at         timestamptz NOT NULL,
    every_ns         bigint      NOT NULL DEFAULT 0,
    timing           smallint    NOT NULL DEFAULT 0,
    payload          bytea,
    max_attempts     integer     NOT NULL DEFAULT 0,
    timeout_ns       bigint      NOT NULL DEFAULT 0,
    not_after        timestamptz,
    scheduled_at     timestamptz NOT NULL,
    wake_at          timestamptz,
    attempts         integer     NOT NULL DEFAULT 0,
    token            uuid,
    run_id           text        NOT NULL,
    last_error       text        NOT NULL DEFAULT '',
    cancel_requested boolean     NOT NULL DEFAULT false,
    finished_at      timestamptz,
    PRIMARY KEY (name, key)
);
CREATE INDEX jobs_wake ON jobs (name, wake_at) WHERE phase IN ('queued', 'running');
CREATE UNIQUE INDEX jobs_token ON jobs (token) WHERE token IS NOT NULL;
CREATE INDEX jobs_finished ON jobs (finished_at) WHERE finished_at IS NOT NULL;
COMMENT ON TABLE jobs IS 'epistemer/jobs schema 1';
`

// schemaDown undoes Schema.
const schemaDown = `DROP TABLE IF EXISTS jobs;
DROP FUNCTION IF EXISTS jobs_now();
DROP TABLE IF EXISTS jobs_clock;
`

// Migrations is Schema split into numbered up and down files, for
// golang-migrate and tools like it: 0001_jobs.up.sql and 0001_jobs.down.sql.
//
//go:embed migrations/*.sql
var Migrations embed.FS
