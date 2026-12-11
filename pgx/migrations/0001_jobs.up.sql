-- epistemer/jobs/pgx schema 1.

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
