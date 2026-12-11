-- Sample source data for the PostgreSQL -> Snowflake backfill example.
CREATE TABLE IF NOT EXISTS customers (
    id      BIGINT PRIMARY KEY,
    name    TEXT   NOT NULL,
    email   TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO customers (id, name, email)
SELECT i, 'customer-' || i, 'customer' || i || '@example.com'
FROM generate_series(1, 10000) AS i
ON CONFLICT (id) DO NOTHING;
