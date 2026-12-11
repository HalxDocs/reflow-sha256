-- 005_partitions.sql: per-run partitions. v1 uses a single 'partition-0';
-- lease fields exist for later distributed claiming + takeover.
CREATE TABLE IF NOT EXISTS partitions (
    id              TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES runs (id),
    partition_key   TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','running','committed','failed','needs-reconciliation')),
    lease_owner     TEXT,
    lease_expires_at TIMESTAMPTZ,
    UNIQUE (run_id, partition_key)
);

CREATE INDEX IF NOT EXISTS idx_partitions_run_id ON partitions (run_id);
CREATE INDEX IF NOT EXISTS idx_partitions_status ON partitions (status);
CREATE INDEX IF NOT EXISTS idx_partitions_lookup ON partitions (run_id, partition_key);
