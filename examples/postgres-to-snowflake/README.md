# Example: PostgreSQL → Snowflake backfill with kill + restart recovery

This is Reflow's first end-to-end demo (Milestone: suggested first demo).

## What it does

1. `sample.sql` creates + seeds `customers` (10k rows; immutable `id` key).
2. Backfill `customers` → Snowflake `PUBLIC.CUSTOMERS`, `merge_upsert` on
   `id`, bounded batches (1,000), keyset pagination.
3. **Kill a worker mid-run; restart it.** The run resumes from the durable
   checkpoint; a retried batch whose outcome was uncertain is reconciled;
   no duplicate logical rows; truthful final status.
4. Show `reflow job batches` timeline + `reconciliation` events.

## Prerequisites

- PostgreSQL 16 with `sample.sql` loaded (Docker Compose loads it).
- Snowflake account + warehouse + database + schema `PUBLIC`.
- Target Snowflake table `PUBLIC.CUSTOMERS` with columns matching source
  (`id NUMBER`, `name VARCHAR`, `email VARCHAR`, `created_at TIMESTAMP_NTZ`)
  or `Validate` reports schema incompatibility. Target key columns for
  `merge_upsert` on `id`. `REFLOW_BATCH_LOG` created by `Prepare`.

## Steps

```bash
cp .env.example .env   # fill SNOWFLAKE_*; keep secrets in env / secret manager
docker compose up -d postgres temporal

export SOURCE_DB_DSN="postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable"

# build CLI + server + worker
make build-only

./bin/reflow-api &      # terminal A
./bin/reflow-worker &   # terminal B  (kill + restart this one during the run)

CLI="./bin/reflow"
$CLI connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN --mode dsn
$CLI connection add snowflake --name warehouse \
    --secret-ref env://SNOWFLAKE_PASSWORD \
    --account "$SNOWFLAKE_ACCOUNT" --user "$SNOWFLAKE_USER" \
    --warehouse "$SNOWFLAKE_WAREHOUSE" --database "$SNOWFLAKE_DATABASE" --schema PUBLIC

$CLI job create customer-backfill \
    --source-connection source-db --destination-connection warehouse \
    --source-table customers --key-column id --key-type integer \
    --destination-database "$SNOWFLAKE_DATABASE" --destination-schema PUBLIC \
    --destination-table CUSTOMERS \
    --merge-keys id --write-semantics merge_upsert \
    --consistency-model immutable_range --batch-size 1000

$CLI job validate customer-backfill
$CLI job plan    customer-backfill
$CLI job run     customer-backfill --yes

# mid-run: kill worker (Ctrl-C / kill PID); restart ./bin/reflow-worker

$CLI job status   customer-backfill
$CLI job batches  customer-backfill
$CLI job events   customer-backfill --output json   # global --output json
```

## Checking "no duplicate logical rows"

```sql
-- Snowflake: merge_upsert keyed on ID; count keys vs rows.
SELECT COUNT(*) AS rows_total, COUNT(DISTINCT ID) AS keys_total FROM CUSTOMERS;
-- equal + no extras:
SELECT COUNT(*) FROM CUSTOMERS WHERE ID < 1 OR ID > 10000;  -- 0

-- Batch replay markers:
SELECT COUNT(*) AS committed_batches, COUNT(DISTINCT BATCH_ID) AS distinct_batches
FROM REFLOW_BATCH_LOG;   -- equal
```

Replay safety holds for tested `merge_upsert` + `append` + batch marker modes;
it does **not** promise exactly-once across arbitrary systems. If a run shows
`needs-reconciliation`, see
[docs/operations/runbooks.md](../../docs/operations/runbooks.md).
