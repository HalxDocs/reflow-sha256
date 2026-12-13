# Checkpoint protocol

A checkpoint records the last source key this run has *confirmed committed* to
the destination. It is the resume point after a crash, a pause, or a lost
worker. It is deliberately boring: monotonic, versioned, and advanced only
after evidence.

## Shape

```go
type Checkpoint struct {
    JobID            string
    RunID            string
    PartitionID      string
    LastCommittedKey *string
    Version          int64
    Status           string
    UpdatedAt        string
}
```

`LastCommittedKey` is a string because the source key may be an integer or a
text key. `KeyType` on the checkpoint key decides how it is compared.

## Advancement

```
load(run, partition) -> cur
read next batch strictly after cur.LastCommittedKey
write batch to destination (idempotency key = batch ID)
verify destination outcome
reconcile if the outcome is uncertain
advance(cur, next)                         # CAS on cur.Version
mark batch committed
```

`Advance` succeeds only when:

1. `next.Version == cur.Version` (compare-and-swap), and
2. `next.LastCommittedKey >= cur.LastCommittedKey` in the source's key
   ordering, and
3. the caller has a confirmed destination outcome.

Equal keys are allowed for an idempotent retry. Moving backwards, or clearing a
non-nil key, returns `ErrCheckpointBackwards`. A stale version returns
`ErrVersionConflict`. The database implementation uses `SELECT ... FOR UPDATE`
+ a conditional `UPDATE`; the in-memory implementation uses a mutex. Both have
tests proving exactly one concurrent advance wins.

## Why versioning

Two workers (or a retried activity and a slow original) can try to advance the
same checkpoint. Without a version, the later write could overwrite a newer
position with an older one. The version turns the update into a CAS: the loser
re-reads and either observes that it is already committed or retries from the
new position.

## Why after the destination

Advancing before the write would let a crash skip records. Advancing after a
reply that the worker never received is also unsafe unless the destination can
prove commit. Reflow therefore follows this order:

- destination commit + marker are atomic;
- `Reconcile` asks the destination whether the batch ID committed;
- only a positive answer advances the checkpoint;
- an unknown answer leaves the batch `needs-reconciliation` and does **not**
  advance the checkpoint.

This is at-least-once delivery with a safe, evidence-based resume point. It is
not generic exactly-once.

## Final reconciliation

At the end of a run, Reflow lists the batches it believes it committed and asks
the destination to confirm each one. `completed` requires every listed batch to
be confirmed with matching counts. Missing batches, unknown outcomes, a failed
list call, or a count mismatch produce `needs-reconciliation` with
`error_code=reconciliation_unverified`.

## Operational checks

- `reflow job status` shows the checkpoint position and counters.
- `reflow job batches` shows each batch's status and counts.
- Compare `checkpoints.last_committed_key`, the max committed batch key, and
  the source max key. They should agree at the end of a completed run.
- Never edit a checkpoint by hand. If it is wrong, diagnose the batch log first
  and start a new run for the missing range.
