-- 004_runs.sql: immutable executions. config_snapshot freezes job
-- configuration at run creation; later job edits don't affect active runs.
-- connection_snapshot captures non-secret connection metadata + secret_ref
-- (references only, never secret values). temporal_workflow_id links to
-- Temporal; Temporal's internal workflow history is NOT stored here.
CREATE TABLE IF NOT EXISTS runs (
    id                   TEXT PRIMARY KEY,
    job_id               TEXT NOT NULL REFERENCES jobs (id),
    project_id           TEXT NOT NULL,
    config_snapshot      JSONB NOT NULL,
    connection_snapshot  JSONB NOT NULL DEFAULT '{}'::jsonb,
    status               TEXT NOT NULL DEFAULT 'created'
        CHECK (status IN ('created','validated','running','paused','completed',
                          'failed','cancelled','needs-reconciliation')),
    temporal_workflow_id TEXT NOT NULL,
    temporal_run_id      TEXT,
    started_at           TIMESTAMPTZ,
    finished_at          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by           TEXT,
    source_count         BIGINT NOT NULL DEFAULT 0,
    destination_count    BIGINT NOT NULL DEFAULT 0,
    batches_completed    INTEGER NOT NULL DEFAULT 0,
    batches_failed       INTEGER NOT NULL DEFAULT 0,
    checkpoint_position  TEXT,
    error_code           TEXT,
    error_message        TEXT,
    UNIQUE (temporal_workflow_id)
);

CREATE INDEX IF NOT EXISTS idx_runs_job_id ON runs (job_id);
CREATE INDEX IF NOT EXISTS idx_runs_project_id ON runs (project_id);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs (status);
CREATE INDEX IF NOT EXISTS idx_runs_created_at ON runs (created_at);
CREATE INDEX IF NOT EXISTS idx_runs_creation_time ON runs (created_at DESC);
