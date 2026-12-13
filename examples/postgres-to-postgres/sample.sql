-- Sample source + destination for the PostgreSQL -> PostgreSQL demo.
-- Loaded automatically by docker-compose (docker-entrypoint-initdb.d).
CREATE TABLE IF NOT EXISTS customers (
    id         BIGINT PRIMARY KEY,
    name       TEXT        NOT NULL,
    email      TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

-- 250 deterministic rows make the demo long enough to span several batches.
INSERT INTO customers (id, name, email, updated_at)
SELECT g,
       'customer-' || g,
       'customer-' || g || '@example.test',
       '2024-01-01T00:00:00Z'::timestamptz
FROM generate_series(1, 250) AS g
ON CONFLICT (id) DO NOTHING;

-- Destination starts empty. Reflow creates _reflow_batch_log alongside it.
CREATE TABLE IF NOT EXISTS customers_dest (
    id         BIGINT PRIMARY KEY,
    name       TEXT        NOT NULL,
    email      TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

-- Append-mode destination: no primary key. Replay safety comes from
-- _reflow_batch_log, not from destination-side deduplication. This file is
-- also applied manually by scripts/e2e-postgres.sh against a scratch DB.
CREATE TABLE IF NOT EXISTS customers_append (
    id         BIGINT,
    name       TEXT        NOT NULL,
    email      TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
