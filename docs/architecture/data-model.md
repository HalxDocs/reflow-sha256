# Data model

Reflow keeps its own state in PostgreSQL. Source and destination data never
lives here; this schema is the system of record for *operations*: what ran,
what committed, how far it got, and who did it.

All identifiers are `TEXT` UUIDs (or deterministic hashes for batches). All
timestamps are UTC `TIMESTAMPTZ`. Migrations are embedded in the binary and
applied once, under an advisory lock, in filename order.

## Tables

### `projects`
Tenant-ish grouping for connections and jobs. v1 is single-tenant in practice,
but every query already carries a project ID so multi-tenancy does not require
a schema rewrite.

### `connections`
Non-secret connection metadata: `project_id`, `kind`, `secret_ref`, and a
`config_json` map (host, port, database, schema, mode…). Credentials are never
stored; `secret_ref` is resolved by the worker at use time.

### `jobs`
Immutable job definition plus a mutable `version` and `config_snapshot`.
A job points at one source connection and one destination connection. Config
changes create a new version so an in-flight run keeps the snapshot it started
with.

### `runs`
One execution of a job. Holds the immutable config snapshot, status
(`created`, `validated`, `running`, `paused`, `completed`, `failed`,
`cancelled`, `needs-reconciliation`), counters, checkpoint position, Temporal
workflow/run IDs, and error fields. `finished_at` is set once the run reaches a
terminal state.

### `partitions`
Logical slices of the source range. v1 uses a single `partition-0` per run;
leases are reserved for multi-worker partitioning. A partition stores its
current cursor and status.

### `batches`
The unit of progress. `id` is the deterministic batch ID (also the idempotency
key sent to the destination). Rows record `source_count`, `destination_count`,
`attempts`, `status`, and scrubbed error details. A batch is created before it
is attempted and updated as it commits, fails, or needs reconciliation.

### `checkpoints`
One row per `(run_id, partition_id)`. Stores `last_committed_key`, a
monotonically increasing `version`, status, and update time. Advancing a
checkpoint is a compare-and-swap: the caller supplies the version it read.

### `audit_events`
Append-only operator actions (create, validate, run, pause, resume, cancel)
with actor, project, target, and scrubbed metadata.

### `run_events`
Append-only run timeline (`run_started`, `batch_committed`, `run_completed`, …)
used by `reflow job events` and diagnosis.

## Invariants

1. A run's `config_snapshot` never changes after creation.
2. A checkpoint never moves backwards and its version only increases.
3. A checkpoint advances only after the destination confirms the batch.
4. A batch ID is deterministic for `(run, partition, range)` and is reused on
   every retry.
5. `_reflow_batch_log` in the destination is the authoritative record of what
   the destination committed.
6. `completed` is only written when final reconciliation confirms every batch;
   otherwise the run is `needs-reconciliation`.
7. Audit and run events are append-only; they are not updated in place.

## Destination-side state

The PostgreSQL destination adds one table in the destination schema:

```sql
_reflow_batch_log (
    batch_id          TEXT PRIMARY KEY,
    run_id            TEXT,
    partition_id      TEXT,
    source_count      BIGINT NOT NULL DEFAULT 0,
    destination_count BIGINT NOT NULL DEFAULT 0,
    status            TEXT NOT NULL DEFAULT 'committed',
    committed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
)
```

It is written in the same transaction as the target change, which makes
"committed" and "marked" the same event. Reflow creates it idempotently in
`Prepare`; operators may pre-create it with the same definition.

## Retention

Operational rows are small compared with data rows, but run/batch/event history
grows with usage. Recommended: retain runs and audit events for the compliance
window, retain committed batch rows for at least the longest replay window, and
archive `run_events` older than the incident-review window. The exact numbers
are deployment policy, not hard-coded.
