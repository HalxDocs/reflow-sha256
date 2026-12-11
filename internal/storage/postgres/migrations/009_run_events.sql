-- 009_run_events.sql: append-only user-facing event history for a run.
CREATE TABLE IF NOT EXISTS run_events (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL REFERENCES runs (id),
    event_type  TEXT NOT NULL,
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb, -- scrubbed
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_run_events_run_id ON run_events (run_id, id);
CREATE INDEX IF NOT EXISTS idx_run_events_type ON run_events (event_type);
CREATE INDEX IF NOT EXISTS idx_run_events_occurred ON run_events (occurred_at);
