# ADR-005: First supported path is PostgreSQL source to Snowflake destination

Status: Accepted
Date: 2026-12-11

## Context
Prove correctness, restartability, operational visibility on one excellent
source→destination backfill before expanding.

## Decision
v1 connector pair: **PostgreSQL source → Snowflake destination.** PostgreSQL:
read-only; stable unique key; integer + text; keyset; schema checks; snapshot /
high-water / immutable-range documented; no raw SQL injection. Snowflake:
staged bulk `COPY` (not row-by-row); per-batch staging; `MERGE` upsert on
stable business keys; `append`; `merge_upsert`; `replace_partition` recognized
but unsupported; transactional `REFLOW_BATCH_LOG`; query/load IDs + counts;
warehouse cost + concurrency controls; `secret_ref`. **Memory** connector for
tests/demos. DynamoDB + Dagster later. First demo: kill worker; restart;
no duplicate logical rows; batch timeline + reconciliation.
