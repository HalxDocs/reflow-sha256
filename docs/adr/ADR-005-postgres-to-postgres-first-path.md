# ADR-005: First supported path is PostgreSQL source to PostgreSQL destination

Status: Accepted (supersedes the Snowflake-first draft)

Date: 2026-12-11 (revised 2026-12-13)

## Context

Prove correctness, restartability, and operational visibility on one excellent
source→destination backfill before expanding. The first draft selected
Snowflake as the destination. Snowflake requires a paid account, and the
connector could not be verified live in this environment. A correctness claim
without live evidence is not acceptable.

## Decision

v1 connector pair: **PostgreSQL source → PostgreSQL destination.**

PostgreSQL source:
- read-only; stable unique key; integer + text keys; keyset pagination;
- schema and permission checks;
- snapshot / high-water / immutable-range documented;
- identifiers validated and quoted; no raw SQL fragments.

PostgreSQL destination:
- each batch runs in **one transaction** on a pinned session:
  `CREATE TEMP TABLE ... (LIKE target) ON COMMIT DROP`,
  `COPY` into staging, `INSERT ... ON CONFLICT (merge_keys) DO UPDATE`
  (`merge_upsert`) or `INSERT` (`append`);
- the target change and a `_reflow_batch_log` marker commit atomically, so a
  batch is either fully applied and marked, or not visible at all;
- replay is detected by `batch_id` before writing and reported as `duplicate`;
- `Reconcile` reads the marker + destination count;
- `replace_partition` deletes the staged batch's partition values and inserts
  the batch in the same transaction.

**Memory** connector remains for tests/demos. DynamoDB + Dagster later.

## Consequences

- The full release gate can run for $0 against local PostgreSQL 16: 250 rows,
  50 batches, worker killed mid-run and restarted, exactly 250 destination
  rows, truthful `completed`.
- The Snowflake connector was removed rather than shipped unverified.
- `append` replay protection depends on `_reflow_batch_log`; the destination
  does not deduplicate duplicate business keys for `append`.
- `merge_upsert` requires a unique constraint / primary key on the merge keys.

## Alternatives considered

- **Snowflake first**: closest to the original plan, but unverifiable without
  a paid account at the time. Rejected for v1.
- **DuckDB**: excellent embedded analytics, but single-writer and CGO; a poor
  shared destination for multiple workers.
- **ClickHouse**: strong analytical ingest, but no unique constraints and no
  general multi-statement transactions, which weakens the atomic batch marker.
