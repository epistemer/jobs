-- S5: jobs/pgx's schema and claim on paper, then run. One table; the wake
-- time of a queued job is available_at and of a running one lease_end, kept in
-- one generated column so one partial index serves Claim and Wait.
CREATE TABLE IF NOT EXISTS jobs_clock (skew interval NOT NULL DEFAULT '0');
INSERT INTO jobs_clock SELECT '0' WHERE NOT EXISTS (SELECT 1 FROM jobs_clock);

-- The store's clock. Production reads the database's now(); a test moves it
-- by updating the one row of jobs_clock (jobstest.Clock.Advance does that).
CREATE OR REPLACE FUNCTION jobs_now() RETURNS timestamptz
LANGUAGE sql STABLE AS $$ SELECT now() + (SELECT skew FROM jobs_clock LIMIT 1) $$;

CREATE TABLE IF NOT EXISTS job (
    name          text        NOT NULL,
    key           text        NOT NULL,
    phase         text        NOT NULL CHECK (phase IN ('queued','running','done','failed','cancelled')),
    scheduled_at  timestamptz NOT NULL,
    wake_at       timestamptz,           -- available_at while queued, lease_end while running; NULL when terminal
    attempts      integer     NOT NULL DEFAULT 0,
    max_attempts  integer     NOT NULL DEFAULT 5,
    token         uuid,
    run_id        text        NOT NULL,
    every_ns      bigint      NOT NULL DEFAULT 0,
    anchor_at     timestamptz NOT NULL,
    last_error    text        NOT NULL DEFAULT '',
    payload       bytea,
    cancel_requested boolean  NOT NULL DEFAULT false,
    finished_at   timestamptz,
    PRIMARY KEY (name, key)
);
CREATE INDEX IF NOT EXISTS job_wake ON job (name, wake_at) WHERE phase IN ('queued','running');
