-- 006_batches.sql: durable per-batch outcomes. id is the deterministic
-- batch ID (idempotency key); batch_key is a stable per-run batch key.
CREATE TABLE IF NOT EXISTS batches (
    id                TEXT PRIMARY KEY,
    run_id            TEXT NOT NULL REFERENCES runs (id),
    partition_id      TEXT NOT NULL DEFAULT 'partition-0',
    batch_key         TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','running','committed','failed','needs-reconciliation')),
    attempts          INTEGER NOT NULL DEFAULT 0,
    source_count      INTEGER NOT NULL DEFAULT 0,
    destination_count INTEGER NOT NULL DEFAULT 0,
    error_code        TEXT,
    error_message     TEXT, -- scrubbed, truncated
    load_id           TEXT,
    query_id          TEXT,
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    UNIQUE (run_id, partition_id, batch_key)
);

CREATE INDEX IF NOT EXISTS idx_batches_run_id ON batches (run_id);
CREATE INDEX IF NOT EXISTS idx_batches_status ON batches (status);
CREATE INDEX IF NOT EXISTS idx_batches_partition ON batches (run_id, partition_id);
CREATE INDEX IF NOT EXISTS idx_batches_batch_status ON batches (status);
