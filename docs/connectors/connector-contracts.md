# Connector contracts

Connectors are isolated behind narrow interfaces; vendor SDKs don't leak into
business logic. Connector authors implement + prove the contract with shared
**contract tests**. First connectors: PostgreSQL source + destination.

The reusable destination suite lives in
`internal/connectors/contracttest`: it checks that an unknown batch is not
reported committed, a write is visible through `Reconcile`, replay of the same
idempotency key is reported as `Duplicate` without changing the row count, and
an empty batch is a verified no-op. Both `memory` and PostgreSQL run it.

## `Source`

```go
type Source interface {
    Plan(ctx context.Context, spec ReadSpec) (Plan, error)
    ReadBatch(ctx context.Context, cursor Cursor, limit int) (Batch, error)
    Close(ctx context.Context) error
}
```

- `Plan`: validate readability, key type + uniqueness, schema compatibility,
  required permissions; estimate count where feasible; describe selected range,
  batch strategy, risks; **non-destructive**. `Validate`-style checks happen
  before a run + at run start.
- `ReadBatch`: **bounded** `limit`; read strictly after `cursor` in stable key
  order; repeatable range; `cursor.Valid=false` = start; `NextCursor` = last
  key; empty batch = done; honor `start`/`end`. Context cancellation +
  deadlines. **No raw SQL injection;** identifiers validated + quoted; no
  unrestricted SQL proxy. No arbitrary transforms with side effects.
- **Consistency:** state which model (`snapshot` / `high_water_mark` /
  `immutable_range`); how concurrent inserts/updates/deletes behave; what
  happens if source records change. Stable, immutable, unique key.
- **Errors:** classify retryable / permanent / uncertain; scrub secrets +
  sensitive payloads; don't log SQL parameters or row payloads; `Close`
  releases resources; don't mutate source unless explicitly a source+dest.

## `Destination`

```go
type Destination interface {
    Validate(ctx context.Context, spec WriteSpec) error
    Prepare(ctx context.Context, spec WriteSpec) error
    WriteBatch(ctx context.Context, batch Batch, idempotencyKey string) (WriteResult, error)
    Reconcile(ctx context.Context, batchID string) (ReconcileResult, error)
    Close(ctx context.Context) error
}
```

- **Supported `write_semantics`.** Declare `append`, `merge_upsert`,
  `replace_partition`, `append` + batch marker, `merge`, `replace`, `snapshot`
  as implemented; return `ErrUnsupported` for unimplemented; `merge_upsert`
  needs stable `merge_keys` (business keys); `append` replay safety needs
  batch marker + dedup; `replace_partition` needs partition + replay rules.
  Never silently weaken semantics.
- **`WriteBatch`:** apply one bounded batch; `idempotencyKey` = deterministic
  `batch_id`. Retried attempts must not duplicate logical records in supported
  modes. Prefer bulk/staged loads over row-by-row (PostgreSQL temporary
  staging table + `COPY` + `ON CONFLICT`; deterministic batch ID; the target
  write and batch marker commit in one transaction). Return `ErrUncertain` when commit status
  can't be determined; return `WriteResult{verified, destination_count,
  source_count, load_id, query_id, duplicate}`; verify counts / query ids /
  batch markers where possible. `DestinationCount`. 
- **`Prepare`:** create staging + batch-log + target checks; idempotent.
- **`Reconcile`:** given `batchID`, return `committed` / `not_committed` /
  `unknown` + counts + ids + scrubbed detail. Called on uncertain outcomes +
  final reconciliation; called on retry; must not create side effects.
- **Atomicity:** commit + batch marker in one transaction where possible; else
  idempotent marker + reconciliation; **checkpoint advances only after
  destination confirmed.** Backpressure + rate limits; destination cost /
  concurrency limits; schema-compatibility checks; `secret_ref`; no plaintext
  secrets.

## `CheckpointStore`

```go
type CheckpointStore interface {
    Load(ctx context.Context, key CheckpointKey) (Checkpoint, error)
    Advance(ctx context.Context, key CheckpointKey, next Checkpoint) error
}
```

- `Load` fresh `version=0 pending` when absent.
- `Advance` only called after confirmed destination; `next.Version` =
  currently loaded version; store checks `version`; **rejects version
  conflicts**; **rejects backwards key**; **monotonic**; writes `version+1`;
  atomic `SELECT FOR UPDATE` + checks + write in one transaction; concurrent
  workers can't both advance; stale workers can't move progress backwards;
  `last_committed_key`, `batch_id`, `status`, `updated_at`. Key type integer
  numeric ordering vs text lexicographic matching source ordering. Replay of
  same key tolerated; can't clear key. DynamoDB later: conditional writes
  (`attribute_not_exists` / version match), `ConditionExpression`, version,
  lease owner + expiry, clock skew + takeover, `ConditionalCheckFailed`,
  monotonic, scalable checkpoint key `job/run/partition`.

## Retry + uncertain semantics (connector responsibility + engine classification)

- Retrying `WriteBatch` with same `batch_id` after any ambiguous failure must
  be safe. Distinguish *not attempted* / *definitely rejected* / *possibly
  committed* / *definitely committed* when the destination exposes it; default
  `unknown → reconcile`.
- No claims of exactly-once for connector modes without tested
  idempotency/reconciliation.

## Contributing checklist

1. Implement `Source` / `Destination` (+ `Validate`, `Prepare`, `Close`,
   `Reconcile`); no vendor types in `internal/engine`, `jobs`, `runs`, `api`.
2. Deterministic + repeatable reads; keyset; ordering key checks.
3. Idempotent writes keyed by `batch_id` + business keys; staged bulk.
4. Reconciliation + verification; query/load IDs; counts; scrubbed errors.
5. Retry classification; permanent vs retryable vs uncertain; rate limiting;
   backpressure; bounded concurrency; `ctx`.
6. Secrets by `secret_ref`; no logging secrets / row payloads / SQL params;
   redaction.
7. **Contract tests:** consistent reads; repeatable ranges; keyset; empty;
   ordering; bounds; idempotent replay; concurrent replay; uncertain recovery;
   reconciliation; verification; error mapping; injection; schema checks;
   throttling; `Close`. Run shared contract suite.
8. **Fault injection:** kill after read; kill after staging; kill after commit
   before response; kill after commit before checkpoint; retry; concurrent
   replay; timeout after accepted; throttling; source change; destination
   unavailable; pause mid-batch; restart.
9. **Release gate** must pass before claiming safe retries for a connector
   mode.
10. Document limitations + guarantees + source consistency + sample.
