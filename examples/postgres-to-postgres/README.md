# PostgreSQL → PostgreSQL example

Backfill a PostgreSQL `customers` table (250 rows) into a second PostgreSQL
table with `merge_upsert`, in bounded batches of 50. Everything runs locally;
no cloud account or paid service is involved.

## What it proves

- Keyset-paginated reads from the source (`customers`, key `id`).
- Transactional destination writes: temp staging table + `COPY` +
  `INSERT ... ON CONFLICT`, with the target change and the
  `_reflow_batch_log` marker committed atomically.
- Checkpoint advancement only after confirmed destination writes.
- Final reconciliation: the run reaches `completed` only because the
  destination confirms all 5 batches (250 rows).
- Crash recovery: kill the worker mid-run, restart it, and the run resumes
  from the durable checkpoint with no duplicate rows (see
  `scripts/e2e-postgres.mjs`/`e2e-postgres.sh` — `make e2e-postgres`).

## Run it

```bash
docker compose up -d postgres temporal   # loads sample.sql automatically
make build

export SOURCE_DB_DSN='postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable'
export DESTINATION_DB_DSN="$SOURCE_DB_DSN"

./bin/reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN --mode dsn
./bin/reflow connection add postgres --name dest-db   --secret-ref env://DESTINATION_DB_DSN --mode dsn

./bin/reflow job create customer-backfill \
    --source-connection source-db --destination-connection dest-db \
    --source-table customers --destination-table customers_dest \
    --key-column id --key-type integer \
    --merge-keys id --write-semantics merge_upsert --batch-size 50 \
    --columns id,name,email,updated_at

./bin/reflow job validate customer-backfill
./bin/reflow job plan     customer-backfill
./bin/reflow job run      customer-backfill --yes
./bin/reflow job status   customer-backfill   # expect status=completed
./bin/reflow job batches  customer-backfill   # 5 batches, all committed
```

Or run the scripted version (including the kill/restart recovery check):

```bash
make e2e-postgres
```

## Variations

- **Append mode:** use `--destination-table customers_append
  --write-semantics append` (drop `--merge-keys`). Replay protection comes
  from `_reflow_batch_log`; the destination does not deduplicate business keys.
- **Replace partition:** use `--write-semantics replace_partition
  --partition-column <col>`; the column must be present in the written columns.

## Verify the destination directly

```sql
SELECT count(*), count(DISTINCT id) FROM customers_dest;          -- 250, 250
SELECT status, count(*), sum(destination_count) FROM _reflow_batch_log GROUP BY status;
```
