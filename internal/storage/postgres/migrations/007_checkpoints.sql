-- 007_checkpoints.sql: durable per-partition progress. Checkpoint advances
-- only after the destination outcome for a batch is confirmed. version +
-- last_committed_key support optimistic concurrency; progress is monotonic.
CREATE TABLE IF NOT EXISTS checkpoints (
    run_id             TEXT NOT NULL REFERENCES runs (id),
    partition_id       TEXT NOT NULL,
    job_id             TEXT NOT NULL,
    last_committed_key TEXT,
    batch_id           TEXT,
    version            INTEGER NOT NULL DEFAULT 0,
    status             TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','running','committed','failed','needs-reconciliation')),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, partition_id)
);

CREATE INDEX IF NOT EXISTS idx_checkpoints_job_id ON checkpoints (job_id);
CREATE INDEX IF NOT EXISTS idx_checkpoints_updated_at ON checkpoints (updated_at);
