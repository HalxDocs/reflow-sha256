# Architecture overview

Reflow = focused, reliable data backfill + recovery tool. **Modular Go
monolith.** Not microservices; split when scaling/security/ownership demands.

## Layers

| Layer | Component | Responsibility |
|---|---|---|
| Experience | `reflow` CLI + `reflow-api` HTTP | configure, validate, plan, run control, status, logs, events; JSON output |
| Control plane | Go API | authN/Z, validation, persistence, Temporal client calls, audit |
| Orchestration | Temporal | durable workflow state, retries, timers, signals, recovery |
| Execution | `reflow-worker` | read, transform, write, verify, reconcile bounded batches; checkpoint advance |
| Metadata | PostgreSQL | jobs, connection metadata, runs, partitions, batches, checkpoints, audit, run events, config versions |
| Checkpoint | PostgreSQL first; DynamoDB later | durable progress; leases (later); monotonic versioned |
| Connectors | `internal/connectors/*` | source reads, destination writes, reconciliation; vendor SDKs isolated |
| External data | PostgreSQL source + destination | connector-managed; secrets by reference |
| Runtime | Kubernetes | API + workers + supporting services |
| Delivery | Argo CD + Kargo | GitOps + promotion |
| Catalog (later) | Dagster | asset lineage + asset scheduling; reflects Reflow execution status |

## Process boundaries

- `cmd/reflow` CLI
- `cmd/reflow-api` HTTP control plane
- `cmd/reflow-worker` Temporal worker
- Same Go module; separate binaries; separate container images.

## Packages (`internal/`)

```
config/          environment config + validation
jobs/            job + connection domain + validation; repo contracts
runs/            run lifecycle + batch + event + status; repo contracts
engine/          deterministic batch IDs; keyset; retry classification; checkpoint advance
checkpoint/      checkpoint store; monotonic + versioned; memory impl
connectors/      Source/Destination/CheckpointStore contracts
  postgres/      keyset PostgreSQL source
  postgres/      keyset source + transactional destination (same package)
  memory/        test/demo + fault injection
storage/postgres repositories + embedded migrations; checkpoint impl
temporal/        BackfillWorkflow; activities; connector factories; client; registration
api/             HTTP handlers + middleware + client
auth/            identity + project authorization
secrets/         secret_ref resolver (env/file; Vault/cloud pluggable)
observability/   structured logging; redaction; metrics
events/          (event types live in runs; append-only run_events + audit_events)
```
