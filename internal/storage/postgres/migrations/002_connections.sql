-- 002_connections.sql: connection metadata only. No plaintext secrets;
-- secret_ref points at an external secret manager. config_json holds
-- non-sensitive settings.
CREATE TABLE IF NOT EXISTS connections (
    id         TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects (id),
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    secret_ref TEXT,
    config_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by TEXT,
    UNIQUE (project_id, name)
);

CREATE INDEX IF NOT EXISTS idx_connections_project_id ON connections (project_id);
CREATE INDEX IF NOT EXISTS idx_connections_kind ON connections (kind);
