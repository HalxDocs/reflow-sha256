# Operational runbooks

Alerts (wire in your monitoring): stalled run; repeated batch failure;
destination throttling; worker saturation; checkpoint not advancing; needs-
reconciliation; failed runs; audit anomalies.

Correlate everything by `job_id`, `run_id`, `workflow_id`, `partition_id`,
`batch_id`, `trace`. Logs are structured + scrubbed. Never paste secrets.

## Failed run

1. `reflow job status NAME` / `reflow run status RUN_ID`.
2. `reflow job events NAME` / `reflow run events RUN_ID` — find first failure
   event; `error_code`, `error`, `retry_scheduled`, `reconciliation`.
3. `reflow job batches NAME` — which batches committed / failed / needs
   reconciliation; `attempts`, `source_count`, `destination_count`,
   `error_code`, `load_id`, `query_id`, `checkpoint_position`.
4. Check Temporal workflow `reflow-run-RUN_ID` (Temporal UI / CLI) for retry
   scheduling + activity history; check worker logs for `batch_id`.
5. Classify `retryable` / `permanent` / `uncertain`.
   - *retryable* (throttling, transient, timeout pre-commit): confirm
     backpressure; resume or start a new run; checkpoint prevents rework of
     committed batches.
   - *permanent* (schema, permissions, validation, unsupported): fix; re-run
     `job validate`; re-run. Checkpoint for current run unchanged past
     committed; failed batch not committed.
   - *uncertain / needs-reconciliation*: see next runbook. **Don't force
     retry without reconciling.**
6. If source changed mid-run, verify `consistency_model`; consider new run on
   a stable snapshot / immutable range / high-water + CDC.

## Needs-reconciliation

1. Find `batch_id`s: `reflow run batches RUN_ID` filter `needs-reconciliation`
   / `reflow run events RUN_ID`.
2. Ask Reflow `Reconcile` (workflow re-runs it for committed; run a manual
   reconciliation against `REFLOW_BATCH_LOG` / destination query ids / counts
   for the `batch_id`).
3. **If destination committed + batch marker present:** mark batch committed;
   advance checkpoint **only if key ordering + version checks pass**; re-emit
   `batch_committed` + `reconciliation`; re-check no duplicates. Because
   retry of a committed `batch_id` replays harmlessly in supported modes,
   `reflow job resume` / retry is safe *after* reconciliation says
   `committed` / `not_committed`, not `unknown`.
4. **If destination didn't commit:** safe retry (idempotent). 
5. **If can't determine:** stop; capture query ids; inspect destination;
   compare source key range + counts + business-key duplicates; open incident;
   don't advance checkpoint; don't drop/recreate target. For `merge_upsert`,
   check duplicate keys in staging; check transaction rollback; check
   `_reflow_batch_log`; inspect the destination transaction and counts.
6. Final reconciliation discrepancy: compare `REFLOW_BATCH_LOG` vs Postgres
   `batches` vs checkpoint `last_committed_key` vs destination counts; run
   reconciliation; re-emit events; don't mark `completed` until truthful.

## Worker restart / deployment replacement

1. `kill` / roll pod / restart worker. Graceful shutdown stops claiming; in-
   flight finishes or safely abandons. No data loss assumed from pod restart.
2. Temporal reschedules in-flight `ReadTransformWrite`; retry safe. Check
   `checkpoint_position` advancing; `checkpoint version` increments; no
   backwards; no `version conflict` storm (rare; check duplicate scheduling
   + lease).
3. `Reflow` doesn't rely on in-memory state; API can restart. Worker
   versioning for workflow definition changes; Temporal patching; don't change
   running workflow shape incompatibly.
4. K8s: `kubectl rollout restart deploy/reflow-worker`; check probes; PDB;
   `worker draining`; `GracefulStopTimeout`. Secrets rotation safe (re-read
   at runtime; no secret in logs).

## Stalled run

- `checkpoint not advancing`, `checkpoint_position` flat; `batches_completed`
  flat; worker saturation; destination throttling; `retry_scheduled`
  repeated; `needs-reconciliation`.
- Check destination latency/throttle; source readability; key column
  ordering; poison batch; `max_attempts`; rate limits too aggressive;
  concurrency vs destination capacity; checkpoint version conflicts.
- `reflow job pause`; inspect; `reflow job resume`. Cancel only after
  assessing in-flight batch. 

## Checkpoint inspection (PostgreSQL)

```sql
SELECT run_id, partition_id, last_committed_key, batch_id, version, status, updated_at
FROM checkpoints WHERE run_id = '...';
SELECT id, batch_key, status, attempts, source_count, destination_count, error_code
FROM batches WHERE run_id = '...' ORDER BY started_at;
SELECT event_type, payload_json, occurred_at FROM run_events WHERE run_id='...' ORDER BY id;
```
Keyset restart position = `last_committed_key`. Source reads strictly
`key > last_committed_key`. **Never** move `last_committed_key` backwards or
increment `version` manually without reconciliation + a checkpoint backup.

## Duplicate logical data incident

1. Confirm `write_semantics` (`merge_upsert` keyed on correct stable business
   keys? `append` + replay protection only prevents *replay* of same batch,
   not duplicate business keys across batches).
2. Find `batch_id`, `load_id`, `query_id`, `source_count`, `destination_count`.
3. Destination-side dedup for `merge_upsert` requires correct `merge_keys`;
   re-run `MERGE` replay of committed `batch_id` is harmless, but *new*
   batches with duplicate business keys may need destination dedup pass.
4. `append` + batch marker prevents duplicate *batch replay*, not duplicate
   logical records if source itself has duplicate business keys.
5. Never promise exactly-once beyond tested connector semantics.

## Secrets incident

Secrets shouldn't appear. If a secret leaks in logs / events / config:
rotate immediately; scrub `audit_events` / `run_events`; check
`RejectPlaintextSecrets`; check `observability.Redact` coverage; check
connector error scrubbing; audit. Secrets belong in external secret manager;
`secret_ref`, not Git / job JSON / CLI history. Don't print connection
strings.
