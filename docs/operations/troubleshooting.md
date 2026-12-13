# Troubleshooting

Start from the run, not from the worker logs. The database is the system of
record, and the destination batch log is the authoritative commit record.

## First five commands

```bash
reflow job status  <job> --output json
reflow job batches <job> --output json
reflow job events  <job> --output json
reflow run list    <job>
psql "$DATABASE_URL" -c "select status, count(*) from batches group by 1"
```

## Symptom → checks

### Run is `needs-reconciliation`

1. Read `error_code` and `error_message` on the run.
2. If `reconciliation_unverified`, ask the destination:
   ```sql
   select batch_id, status, destination_count
   from _reflow_batch_log
   where run_id = '<run id>';
   ```
3. Compare with `batches` and `checkpoints` in the control database.
4. If the destination confirms every committed batch, the final check probably
   failed transiently; re-run reconciliation (or start a new run over the
   remaining range) rather than editing status by hand.
5. If a batch is missing from the destination log, do not advance the
   checkpoint. Restart the run; the same deterministic batch ID will be retried
   and the missing write applied.

### Checkpoint is not advancing

- A batch may be `pending` or `committed` without a confirmed checkpoint.
- Look for `ErrUncertain` / lost-response retries in the worker logs.
- Confirm the destination has the batch marker.
- Confirm the checkpoint version has not been advanced by another worker.
- Never clear the checkpoint to "force" progress; that can skip records.

### Duplicate logical rows

- `merge_upsert` needs a unique constraint / primary key on the merge keys.
  Without it, `ON CONFLICT` cannot protect you.
- `append` relies on `_reflow_batch_log` for replay detection; it does not
  deduplicate repeated business keys.
- Check `batches.attempts` and `_reflow_batch_log` for the same batch ID.
- If the destination log has one marker but two row sets, the write semantics
  were wrong for the data (for example, `append` on a keyed table).

### Batch keeps failing

1. `reflow job batches <job>` and read the scrubbed error.
2. Permanent errors (`ErrPermanent`: data, constraint, syntax, permission) will
   not fix themselves; correct the schema or config.
3. Retryable errors (`ErrRetryable`: connection, resource, operator
   intervention) usually clear; check database health and pool saturation.
4. `ErrUncertain` means the worker could not tell whether the write committed.
   Reconcile before retrying blindly.

### Worker crash / pod restart

Temporal re-delivers the activity. Recovery is safe because:

- the batch ID is deterministic;
- the destination write and marker are atomic;
- replay is detected from the marker;
- the checkpoint advances only after confirmation.

Confirm with `reflow job status`: checkpoint position should resume, not reset.

### API returns 401

Set `REFLOW_API_TOKEN` for the CLI to the same value the API expects. In
production the API refuses to start without a token. In development an empty
token is allowed.

### Validation fails before a run

- `connectivity`: host/port/DSN wrong, or database down.
- `credentials`: secret ref unresolved, wrong user/password, or missing file
  root for `file://`.
- `schema_compatibility`: source/destination columns or types disagree.
- `required_permissions`: source needs `SELECT`; destination needs
  `INSERT`/`UPDATE`/`DELETE` (for `replace_partition`) plus `CREATE` for the
  batch log (or a pre-created log table).

## Escalation data

Collect: run ID, job ID, Temporal workflow/run IDs, batch IDs, the destination
batch-log rows for the run, and the last 200 worker log lines with secrets
already scrubbed. Never paste DSNs or tokens into tickets.
