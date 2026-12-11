-- 003_jobs.sql: reusable backfill job definitions. config_json stores the
-- job configuration; credentials are never stored here.
CREATE TABLE IF NOT EXISTS jobs (
    id                       TEXT PRIMARY KEY,
    project_id               TEXT NOT NULL REFERENCES projects (id),
    name                     TEXT NOT NULL,
    source_connection_id     TEXT NOT NULL REFERENCES connections (id),
    destination_connection_id TEXT NOT NULL REFERENCES connections (id),
    config_json              JSONB NOT NULL,
    version                  INTEGER NOT NULL DEFAULT 1,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by               TEXT,
    UNIQUE (project_id, name)
);

CREATE INDEX IF NOT EXISTS idx_jobs_project_id ON jobs (project_id);
CREATE INDEX IF NOT EXISTS idx_jobs_job_status ON jobs (project_id, name);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs (created_at);
