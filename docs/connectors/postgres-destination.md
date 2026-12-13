# PostgreSQL destination

`internal/connectors/postgres` implements both the source and the destination.
The destination is the reference implementation of the connector contract: it
is the one whose atomicity the recovery model assumes.

## Write path

Each batch runs in **one transaction on one pinned session**:

```sql
CREATE TEMP TABLE _reflow_stage_<hash> (LIKE <target>) ON COMMIT DROP;
COPY _reflow_stage_<hash> FROM STDIN;            -- binary COPY via pgx
-- merge_upsert:
INSERT INTO <target> (...) SELECT ... FROM _reflow_stage_<hash>
  ON CONFLICT (<merge_keys>) DO UPDATE SET <non_key> = EXCLUDED.<non_key>;
-- append:
INSERT INTO <target> (...) SELECT ... FROM _reflow_stage_<hash>;
-- replace_partition: first, only the staged partition values:
DELETE FROM <target> WHERE <partition_column>
  IN (SELECT DISTINCT <partition_column> FROM _reflow_stage_<hash>);
INSERT INTO <target> (...) SELECT ... FROM _reflow_stage_<hash>;

INSERT INTO <schema>._reflow_batch_log (batch_id, ...) VALUES ($1, ..., 'committed');
COMMIT;
```

Pinning matters: temp tables are session-scoped, so the staging table, `COPY`,
target write, marker, and commit must share a `*sql.Conn`-equivalent (one
acquired `pgxpool.Conn`). A pool-level `Exec` would break the batch.

## Why this is safe to retry

- The target change and the `_reflow_batch_log` marker commit **atomically**:
  a batch is either fully applied and marked, or invisible.
- `batch_id` is the table's primary key. A replay is detected before writing
  and reported as `Duplicate: true` with the originally recorded count.
- A concurrent committer of the same batch surfaces as a unique violation on
  the marker; the writer then reconciles by batch ID and reports `Duplicate`.
- A lost commit reply returns `ErrUncertain`; the engine reconciles instead of
  blindly retrying.

## Semantics

| Mode | Guarantee | Requirement |
|---|---|---|
| `merge_upsert` | one logical row per merge key; replays update in place | unique constraint / PK on merge keys |
| `append` | each committed batch appears once | none on target; replay detection via marker |
| `replace_partition` | staged partitions fully replaced, atomically | `partition_column` among written columns; `DELETE` permission |

`replace_partition` only deletes partition values present in the staged batch,
so a misconfigured job cannot wipe unrelated partitions.

## Reconciliation

`Reconcile(batchID)` reads `_reflow_batch_log`:

- row present with `status='committed'` → committed + destination count;
- no row → `not_committed`;
- query failure → `ErrUncertain` with `status='unknown'`.

## Validation and preparation

- `Validate` checks connectivity, target readability (`SELECT ... LIMIT 0`),
  and that every merge key / requested / partition column exists.
- `Prepare` creates `_reflow_batch_log` idempotently; operators may pre-create
  it with the same definition (see data model doc).
- Identifiers are validated (`jobs.ValidateIdentifier`) and quoted; values go
  through binary `COPY`, never string interpolation.
- SQLSTATEs are classified: `08*`/`40*`/`53*`/`57*` → retryable;
  `22*`/`23*`/`42*` → permanent.

## Tests

Live tests (gated on `TEST_POSTGRES_DSN`) cover idempotent replay for all three
semantics, upsert-in-place, reconciliation states, unsafe-spec rejection, and
the shared contract suite. SQL builders have DB-free unit tests.
