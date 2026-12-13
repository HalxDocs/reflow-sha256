> **Revision (2026-12-13):** the original plan selected Snowflake as the first
> destination. It has been replaced by PostgreSQL so the full correctness and
> recovery gate can be verified locally for $0. Snowflake-specific notes below
> are retained only as historical context.

# Reflow — Structured Build Plan

> **Source:** *Reflow Project Architecture and Integration Plan* v1.0 (December 2026), 15-page PDF.
> **Note:** This model cannot ingest PDFs directly; the document was extracted with `pdftotext` and read in full. Nothing below is invented — items not in the source are marked *(my addition)*.
> **Environment check (this machine):** Go 1.26.8, Docker 29.8.2 (daemon running), git 2.53. No `kubectl` / `helm` / `kind`. Working directory `/home/halxdocs/Desktop/reflow` is empty; no git repo yet.
> **Status:** Planning only. No code has been written or tested.

---

## 0. One-paragraph summary

**Reflow** is an open-source, self-hostable data-operations platform. Its promise: *every long-running data backfill, migration, or recovery job is observable, recoverable, and safe to run again.* It coordinates bounded batch work, tracks durable per-batch progress and checkpoints, applies retry / rate-limit / backpressure policy, makes retries idempotent where the connector allows it, reconciles uncertain outcomes, and leaves an audit trail of what completed, what failed, and what remains. It **composes** Temporal + Kubernetes + GitOps + a warehouse + a database; it **replaces none** of them.

- **Language:** Go (API, CLI, workers, connector SDK, tooling)
- **First vertical slice:** `Go CLI/API → PostgreSQL source → Temporal workflow → Go worker → PostgreSQL transactional destination → PostgreSQL run metadata/checkpoint → crash-and-retry test`
- **First connector pair:** PostgreSQL → PostgreSQL, one excellent backfill, proven correctness + restartability + operational visibility
- **Shape:** modular monolith; CLI-first; separate API / worker / CLI binaries sharing Go modules; Kubernetes deployment; Docker Compose local quickstart; Helm chart; Argo CD + Kargo examples. Dashboard + hosted offering later.

---

## 1. What to build (scope)

### MVP scope
- Create, validate, plan, start, pause, resume, cancel, inspect backfill jobs.
- Read from **PostgreSQL**, write to a second **PostgreSQL** table, bounded batches.
- Track job configuration, run status, batch outcomes, checkpoints, audit events, config versions.
- **Temporal** for durable orchestration, retry policies, timeouts, workflow recovery.
- Go CLI + HTTP API. (Minimal web UI *after* CLI/API stable.)
- Dry-run validation + a clear, non-destructive **plan** before execution.
- Structured logs, metrics, traces.
- Core user journey: **Configure → Validate → Plan → Run → Observe → Recover → Verify.**

### Later scope
- DynamoDB source/destination connector; DynamoDB checkpoint/coordination backend.
- Dagster integration (asset-aware backfills, materialization visibility, asset-triggered runs).
- Kubernetes-native worker scaling, multi-tenancy; RBAC, SSO, approvals, notifications.
- Hosted control plane, enterprise audit.
- Argo CD + Kargo deployment examples (moved into packaging milestone; expand later).

### Non-goals for v1
- Not a general-purpose ETL/ELT engine; not a Dagster replacement.
- Not a workflow engine; not a Temporal replacement.
- Not a universal schema-migration framework.
- **No automatic exactly-once guarantees across arbitrary external systems.** Safe retries only for connector modes with tested idempotency/reconciliation semantics.
- No complex microservices before a demonstrated scaling need.
- No scope creep: one reliable source→destination backfill path first.

### Product contract to settle first (Milestone 0)
Problem statement · run lifecycle · **consistency model** · CLI UX · connector guarantees. Exit test: the team can say exactly what "a completed batch" means, including what happens when an outcome is *unknown*.

---

## 2. Core invariants (non-negotiable engineering rules from the plan)

1. **At-least-once is the realistic baseline.** A worker can write a batch to the destination and crash before recording success; on retry the same batch may be delivered again. The system *must tolerate repeated attempts*. Never promise generic exactly-once.
2. **Deterministic batch identity.** Batch ID derived from immutable run configuration + source partition + key range. Stable across retries.
3. **Bounded, repeatable ranges.** Fixed-size pages; limited in-flight batches; explicit memory limits; **keyset pagination over a stable indexed key**; never naive `OFFSET`. Ordering key = immutable primary key or consistent snapshot strategy.
4. **Deterministic transforms** where possible.
5. **Idempotent / reconcilable destination writes.** Staging area + **deterministic batch ID** + **business keys**; `append` / `merge-upsert` / `replace-partition` semantics declared explicitly. Repeated attempts must not create duplicate logical records.
6. **Verify before advancing.** Confirm destination outcome (load/query IDs, batch markers, destination counts). **Only after the destination outcome is known**, advance checkpoint + mark batch complete. **Uncertain outcomes → reconcile, don't blindly retry or advance.** Uncertain terminal state = `needs-reconciliation`.
7. **Checkpoint monotonicity.** A stale worker must not move progress backwards; conditional updates / version checks; one active partition owner (leases if needed).
8. **Temporal owns run execution; Reflow owns business-level run truth.** Workflow = coordination; activities = side effects. No direct network/DB/warehouse calls in workflows; no reading wall-clock or non-determinism in workflow code. Don't store Temporal's internal history in Reflow tables; link Reflow runs to Temporal workflow IDs. Workflow changes need Temporal versioning/patching; stable workflow IDs; defined duplicate-start behavior; worker versioning for rolling upgrades.
9. **Source consistency model is explicit.** Choose per connector: consistent snapshot / high-water mark + CDC catch-up / app-defined immutable range. Document it. Guard against records changing mid-run (inserts/deletes/updates).
10. **Configuration snapshot.** Job config is immutable per run; snapshot at run creation; later edits don't affect active runs.
11. **Bounded everything.** Concurrency limits globally / per job / per connector / per destination; backpressure on latency/throttling; bounded retries with exponential backoff + jitter; separate retryable vs permanent errors; max attempts; graceful shutdown / worker draining; in-flight work finished or *safely abandoned*; stop claiming new batches.
12. **Security baseline.** No plaintext credentials in job config, logs, CLI history, or Git. `secret_ref` + external secret manager; least-privilege roles; short-lived cloud creds; TLS in transit; encryption at rest; project-level authorization on jobs/connections/runs/logs; redact SQL params, tokens, PII, connector error payloads; audit actor + action; validate/constrain user-supplied queries (**not an unrestricted SQL proxy**); never print credentials/connection strings.
13. **Temporal vs Dagster boundary.** Temporal owns individual run execution, retries, pause/resume, checkpoints. Dagster (optional) owns data-asset definitions, dependencies, asset-level scheduling, materialization reporting. One source of truth for status: Reflow owns execution status; Dagster reflects it. No dual authority.
14. **GitOps boundary.** Argo CD reconciles cluster state to Git; Kargo promotes immutable releases (image digest, not `latest`) dev → staging → production with test/smoke + human gate. Kargo promotes **software releases, never customer data backfills**; data-operation definitions are separate from app release promotion. Argo CD deploys Reflow, not customer backfills.
15. **Observability propagation.** Structured logs + `job_id`, `run_id`, `workflow_id`, `partition_id`, `batch_id`, `project_id`, trace context; metrics + events per run; append-only audit events; retention policies; no large logs / row payloads in metadata tables.

---

## 3. Reference architecture

### Layers
| Layer | Component | Responsibility |
|---|---|---|
| Experience | CLI / HTTP API | Job configuration, validation, run control, status, logs |
| Control plane | Go API service | AuthN/Z, validation, persistence, Temporal client calls |
| Orchestration | Temporal | Durable workflow state, retries, timers, signals, recovery |
| Execution | Go workers | Read, transform, write, validate, reconcile batches |
| Data catalog | Dagster (optional) | Asset lineage, materialization, asset-level scheduling |
| Metadata | PostgreSQL | Jobs, connection metadata, runs, batches, audit events, config versions |
| Checkpoint store | PostgreSQL first; DynamoDB later | Batch progress, leases / partition state where justified |
| External data | PostgreSQL source / PostgreSQL dest (+ DynamoDB later) | Connector-managed source & destination |
| Runtime | Kubernetes | Runs API, workers, supporting services |
| Delivery | Argo CD + Kargo | GitOps reconciliation + promotion of tested releases |

### Request / execution flow
```
Engineer / CI
   │ CLI or HTTP
   ▼
Reflow Go API ──► PostgreSQL (jobs, runs, batches, checkpoints, audit, metadata)
   │ start / signal / query workflow
   ▼
Temporal Cluster
   │ schedules activities
   ▼
Reflow Go Workers
   ├──► PostgreSQL source connector
   ├──► PostgreSQL destination connector  (temp staging + COPY + ON CONFLICT/batch log)
   └──► PostgreSQL checkpoint / run updates
   (optional) Reflow ↔ Dagster adapter: run launch + materialization/lifecycle events

Release:  Git repo ──► Kargo promotion ──► env Git revision ──► Argo CD sync ──► Kubernetes
```

### Recommended logical architecture
- **Modular Go monolith**; clear package boundaries; narrow interfaces; dependency injection at process startup; no global clients / hidden singletons; business logic independent of vendor SDKs.
- **Separate binaries sharing modules:** `reflow` (CLI), `reflow-api`, `reflow-worker`. Separate container images for API + worker even before separate repos.
- **Separate services only** when scaling / security / ownership demands. Keep API + worker stateless. One worker Deployment first; scale replicas on queue depth, CPU, throughput, downstream capacity.
- **Context propagation:** `context.Context` for cancellation + deadlines across API requests and connector operations.
- **Kubernetes:** Deployments (not Jobs) for stateless API + workers; Jobs only for bounded one-offs; ConfigMaps for non-secrets; Secrets / external secret manager; readiness/liveness/startup probes; resource requests+limits; PodDisruptionBudgets; network policies; least-privilege service accounts; separate service accounts for API vs worker; don't rely on pod restarts for recovery. Kubernetes is *not* required for local development.

---

## 4. Technology choices and how each integrates

| Technology | Role | Integration notes (condensed from plan) |
|---|---|---|
| **Go** | All app + execution code | `context.Context`; narrow `Source` / `Destination` / `CheckpointStore` / `JobRepository` interfaces; structured logging; bounded memory; `append` style writes; idiomatic CLI. Recommended pinned version in `go.mod` *(my addition: Go 1.26.8 is installed; pick an LTS-style pinned toolchain + `golangci-lint`, `go vet`, `-race`, `goreleaser` or plain `go build` for images)* |
| **Temporal** | Durable execution + recovery | `BackfillWorkflow(runID)`: load immutable config → validate source/dest → determine partitions/key ranges → per bounded batch: `ReadTransformWrite` activity → persist durable batch outcome → update progress → respect pause/resume/cancel signals → reconcile → mark completed. Deterministic workflows; all side effects in activities; activity timeouts; heartbeats on long activities; bounded retries; signals for pause/resume/cancel with defined in-flight semantics; stable workflow IDs; duplicate-start policy; `RetryPolicy` + permanent-vs-retryable `ApplicationError` classification; versioning/patching. **Critical:** Temporal retries when it can't determine completion → retries must be idempotent or reconciled. Temporal's persistence ≠ Reflow's app metadata. |
| **PostgreSQL** | System-of-record + initial checkpoint store | Reflow metadata DB. Transactions can atomically record batch completion + checkpoint advance *when destination & checkpoint share the transactional system*; cross-system writes need idempotency + reconciliation. Keyset pagination source connector; stable ordering keys; read consistency (snapshot / high-water) per connector contract. Credentials never in tables; `secret_ref` + non-sensitive `config_json`. UUIDs; FKs; indexes. |
| **PostgreSQL** | Operational destination | **Bulk load, not row-by-row.** `CREATE TEMP TABLE ... (LIKE target)`, `COPY` into staging, `INSERT ... ON CONFLICT` upsert or `INSERT` append; target change + `_reflow_batch_log` marker in one transaction; deterministic batch ID; `Reconcile`; declared semantics `append` / `merge-upsert` / `replace-partition`; `secret_ref`. |
| **DynamoDB** *(later)* | Optional distributed checkpoint / lease backend; source/dest connector | Add when horizontally scalable checkpoint/leases or AWS-native workloads justify it. Key = job/run/partition; conditional writes (compare-and-swap + version); `lease_owner` + `lease_expires_at`; clock-skew + takeover; monotonic progress; `batch_id` idempotency keys; enough info to reconcile uncertain outcomes; workload identity / IRSA; don't adopt merely to showcase. |
| **Dagster** *(later)* | Optional data-asset orchestration | NOT a second run engine. Dagster asset/job or resource launches Reflow run via API; passes partition ranges / asset metadata; receives lifecycle events or HTTP callbacks; receives materialization updates; Reflow validates + snapshots run config; status source-of-truth = Reflow. MVP-style adapter = small HTTP integration or Dagster resource/op, **not** embedding Dagster in the Go process. |
| **Kubernetes** | Production runtime + worker isolation | See §3. Helm chart for API + workers; separate Deployments + service accounts; optional dev-only deps; autoscaling guidance; rolling upgrades with workflow compatibility + worker versioning; secret rotation. |
| **Argo CD** | GitOps reconciliation | K8s manifests or Helm chart + example `Application`s; environment overlays (dev/staging/prod); secrets *not* in Git (external secrets); health checks; sync policies; production may require manual approval; deploys Reflow components; Temporal + databases external by default. Ship **examples after** local Docker + Helm work. |
| **Kargo** | Release promotion | Freight = immutable image digest → dev → staging (integration + recovery + smoke tests + migration-compat checks) → human/policy gate → production; Kargo updates Git; Argo CD syncs. Use Kargo for release progression only. |

---

## 5. Data model (PostgreSQL, keep it small and explicit)

| Table | Key fields / purpose |
|---|---|
| `projects` | `id`, `name`, `created_at` — grouping + tenancy boundary |
| `connections` | `id`, `project_id`, `kind`, `secret_ref`, `config_json`, `created_at` |
| `jobs` | `id`, `project_id`, `name`, `source_connection_id`, `destination_connection_id`, `config_json`, `version` |
| `runs` | `id`, `job_id`, `config_snapshot`, `status`, `temporal_workflow_id`, `started_at`, `finished_at` |
| `partitions` | `id`, `run_id`, `partition_key`, `status`, `lease_owner`, `lease_expires_at` |
| `batches` | `id`, `run_id`, `partition_id`, `batch_key`, `status`, `attempts`, `source_count`, `destination_count`, `error_code` |
| `checkpoints` | `run_id`, `partition_id`, `last_committed_key`, `version`, `updated_at` |
| `audit_events` | `id`, `actor`, `action`, `resource_type`, `resource_id`, `metadata_json`, `occurred_at` (append-only) |
| `run_events` | `id`, `run_id`, `event_type`, `payload_json`, `occurred_at` — user-facing event history |

**Checkpoint record shape** *(from §6 of source)*: `job_id` / `run_id`, `partition_id`, `last_committed_key`, `batch_id`, `version`, `status`, `updated_at`.
**Batch status lifecycle:** `pending` → `running` → `committed` | `failed` | `needs-reconciliation`. *(Checkpoint model in source lists those values; run-level status adds paused/cancelled/completed — my normalization.)*
**Run-level status:** `created` → `validated` → `running` ↔ `paused` → `completed` | `failed` | `cancelled`, plus `needs-reconciliation`. *(My normalization of the API verbs in source.)*

**Design rules:**
- Consistent ID strategy (UUIDs); FKs; unique keys on `(run_id, partition_id, batch_key)` etc. *(unique-key detail is my recommendation)*
- Indexes on `project_id`, `job_id`, run status, run creation time, batch status, partition lookups.
- Snapshot `config_snapshot` at run creation.
- Append-only audit events for important user actions.
- **No large logs or row payloads** in metadata tables; logs/traces or object storage instead.
- Retention policies for detailed batch records + event history.

---

## 6. Batch protocol (the heart of correctness)

1. **Derive** `batch_id` deterministically from immutable run config + source partition + key range.
2. **Read** a bounded, repeatable range using stable ordering (immutable primary key / snapshot); **keyset pagination**; `limit`.
3. **Transform** deterministically where possible.
4. **Write** to a staging area or idempotent destination op; attach `batch_id` + business keys.
5. **Commit/merge** keyed on `batch_id` + business keys so retries don't duplicate logical records.
6. **Verify** outcome: load/query IDs, batch markers, source vs destination counts/keys where supported.
7. **Only after confirmed destination outcome:** `Advance(checkpoint)` + mark batch `committed`, in a single atomic update where possible (PostgreSQL checkpoint case); checkpoint updates are monotonic + versioned.
8. **Uncertain outcome:** state `needs-reconciliation`; **reconcile first**, don't retry blindly or advance. Retry only what's safe; retryable vs permanent error split; exponential backoff + jitter; max attempts.

### Source consistency (pick + document per connector)
- PostgreSQL v1 default recommendation *(my choice, source leaves it open)*: **repeatable-read transaction snapshot** or **high-water mark + keyset** for immutable/append data; document behavior for concurrent inserts/updates/deletes. High-water mark alone doesn't capture late-arriving or changed rows; CDC catch-up or app-defined immutable ranges for mutable tables.
- Reject naive offset pagination; protect against records changing during the run.

### Failure cases to test
- Worker crashes **before** writing destination.
- Worker writes destination **successfully but crashes before recording success.**
- **Network timeout after destination accepted the batch.**
- Two workers attempt same partition (lease expiry / duplicate scheduling).
- Source records change during backfill.
- Destination throttled / unavailable.
- Job paused while a batch is in flight.
- Deployment replaces workers mid-workflow.
- Workflow definition upgraded while old runs active.
- **Duplicate starts.**

### Release gate (critical uncertainty test — blocks calling MVP production-ready)
Simulate a destination write that **succeeds while the worker loses the response**; prove a retry creates **no duplicate logical data**; prove the run reaches a **truthful final status.**

---

## 7. Connector contracts (Go interfaces — conceptual, not final API)

```go
type Source interface {
    Plan(ctx context.Context, spec ReadSpec) (Plan, error)
    ReadBatch(ctx context.Context, cursor Cursor, limit int) (Batch, error)
}

type Destination interface {
    Prepare(ctx context.Context, spec WriteSpec) error
    WriteBatch(ctx context.Context, batch Batch, idempotencyKey string) (WriteResult, error)
    Reconcile(ctx context.Context, batchID string) (ReconcileResult, error)
}

type CheckpointStore interface {
    Load(ctx context.Context, key CheckpointKey) (Checkpoint, error)
    Advance(ctx context.Context, next Checkpoint) error
}
```

**Rules:** explicit cursor semantics per connector; explicit destination write guarantees; retryable/permanent error mapping; contract tests; connectors differ — don't force a uniform guarantee.

---

## 8. API + CLI surface

### HTTP API *(potential v1; verbs match MVP)*
```
POST   /v1/jobs                      Create a job.
GET    /v1/jobs/{id}                 Read job configuration and status.
POST   /v1/jobs/{id}:validate       Validate configuration, connectivity, schema, permissions.
POST   /v1/jobs/{id}:plan           Generate a non-executing plan.
POST   /v1/jobs/{id}/runs           Start a new immutable run.
GET    /v1/runs/{id}                Read run status and progress.
POST   /v1/runs/{id}:pause          Request pause.
POST   /v1/runs/{id}:resume         Resume a paused run.
POST   /v1/runs/{id}:cancel         Request cancellation.
GET    /v1/runs/{id}/batches        Inspect batch-level outcomes.
GET    /v1/runs/{id}/events         Read run event history.
```
- Job creation fields: source, destination, query or selection boundary, batch size, concurrency, checkpoint strategy, write semantics; which records/range; validation.
- Pause semantics define what happens to an in-flight batch; cancel likewise; duplicate-start behavior defined.
- AuthN/Z server-side; project-level authorization; OpenAPI spec (`api/openapi.yaml`).

### CLI
```
reflow init
reflow connection add postgres   --name source-db
reflow connection add postgres --name dest-db --secret-ref env://DESTINATION_DB_DSN --mode dsn
reflow job create   customer-backfill
reflow job validate customer-backfill
reflow job plan     customer-backfill
reflow job run      customer-backfill
reflow job status   customer-backfill      (source uses run status; normalized naming — my note)
reflow job pause    customer-backfill
reflow job resume   customer-backfill
```
Doc's original verbs: `job create/plan/run`, `run status/pause`. Source §3 uses `job pause`/`job resume`, §9 suggests `run status/run pause`. **Freeze in Milestone 0.** *(Source conflict noted honestly.)*

- Nouns + verbs predictable. `--output json`. `--timeout`. `--yes` for automation. CI/script-friendly. Meaningful **exit codes**.
- Destructive or expensive actions explicit; require confirmation unless `--yes`.
- **Never print credentials or sensitive connection strings.**
- `plan` is **non-destructive**: selected range, estimated record count where feasible, batch strategy, rate limits, risks.
- `validate` checks config, credentials, connectivity, schema compatibility, required permissions.

---

## 9. Security · Reliability · Observability

**Security** *(see invariants §2.12)* + least-privilege DB roles; secret manager; `secret_ref`; no secrets in repo/Git; redaction list (SQL params, tokens, PII, connector error payloads); audit trail; query constraints.

**Reliability controls**
- Bound concurrency globally / per job / per connector / per destination.
- Backpressure on destination latency / throttling.
- Retryable vs permanent errors; exponential backoff + jitter; max attempts; `needs-reconciliation`.
- Graceful shutdown + draining; schema-compatibility checks; backward-compatible deploys.

**Observability**
- **Metrics:** records read/written; batches completed/failed; retries; throughput; lag; active workers; connector latency.
- **Logs:** structured; `job_id`, `run_id`, `workflow_id`, `partition_id`, `batch_id`; redacted.
- **Traces:** API request → Temporal workflow → activity → connector call.
- **Events:** run created, started, paused, resumed, batch committed, retry scheduled, failed, completed; plus `needs-reconciliation`.
- **Alerts:** stalled run; repeated batch failure; destination throttling; worker saturation; checkpoint not advancing.

---

## 10. Deployment & release architecture

### Local development
- **Docker Compose:** Reflow API, worker, PostgreSQL, Temporal local dev server; sample data; **fast quickstart, no cloud account needed.** Destination DSN via env var or git-ignored local secret file. DynamoDB Local when that connector lands. Git-init + `.gitignore`.
- Verified on this machine: Go 1.26.8, Docker 29.8.2 running, git. Missing: `kubectl`, `helm`, `kind` (only needed for milestone 6).

### Kubernetes (production target)
- Helm chart `charts/reflow`. Separate API/worker Deployments + service accounts. Temporal + production DBs external by default; optional dev-only in-cluster deps. Resource requests/limits, probes, autoscaling, network-policy examples. Rolling upgrades + workflow versioning. PDBs.

### CI/CD + Argo CD + Kargo flow
1. CI tests, builds, scans Go binaries + container images.
2. CI publishes immutable images + digest.
3. Dev environment receives new revision.
4. Kargo promotes to staging after checks.
5. Staging: connector integration + workflow-recovery + smoke tests + migration compatibility.
6. Human approval / policy gate.
7. Kargo updates prod desired state; Argo CD reconciles cluster.

### Architecture Decision Records (to write in `docs/architecture/`, see `adr/` *(my dir; source says ADRs)*)
- **ADR-001:** Temporal is the durable execution engine for Reflow runs.
- **ADR-002:** Dagster is an optional data-asset integration, not the batch execution authority.
- **ADR-003:** PostgreSQL is the initial system of record and checkpoint backend.
- **ADR-004:** Batch delivery is at-least-once; connector-specific idempotency + reconciliation provide safe retries.
- **ADR-005:** First supported path is PostgreSQL source → PostgreSQL destination.
- **ADR-006:** Kubernetes is production target; Docker Compose is local quickstart.
- **ADR-007:** Argo CD reconciles desired cluster state; Kargo promotes releases between environments.

---

## 11. Testing strategy

| Level | What to verify |
|---|---|
| Unit | Batch planning, cursor logic, config validation, retry classification, checkpoint monotonicity |
| Connector contract | Consistent reads, idempotent writes, reconciliation, error mapping; shared contract test suite |
| Integration | PostgreSQL → PostgreSQL end-to-end, realistic schemas + batch sizes |
| Temporal | Signals, retries, timeouts, determinism, version compatibility; kill/restart recovery |
| Fault injection | Kill workers, drop connections, delay responses, throttle destination, restart pods, **write-committed-but-response-lost** |
| Concurrency | Duplicate starts, lease contention, parallel partitions, stale checkpoint updates |
| Deployment | Rolling restart, API upgrade, secret rotation, workflow version upgrade with active runs, GitOps sync |
| Security | Credential redaction, authorization boundaries, SQL injection, dependency scanning |

Rule: **tests prove behavior under failure, not only successful data movement.** Fault-injection + recovery scenarios in §6.

---

## 12. Milestone plan (how I will build it, in order)

The source recommends **stop at each exit criterion; don't showcase everything at once.** Order follows "too many technologies in v1 → keep minimal" + "first vertical slice, then packaging, then GitOps, then ecosystem."

### Phase A — foundation
| # | Milestone | Deliverables | Exit criterion |
|---|---|---|---|
| **0** | **Product contract** | Problem statement; run lifecycle; **consistency model**; CLI UX; connector guarantees; batch-id scheme; pause/cancel-in-flight semantics; write semantics; retention. Freeze CLI verb set + API shape. 7 ADRs. | Can explain exactly what a completed batch means, incl. unknown outcome. |
| **1** | **Go foundation** | `git init`; Go module `github.com/<org>/reflow` *(name TBD by user)*; repo layout §13; config loading; `cmd/reflow` + `cmd/reflow-api` + `cmd/reflow-worker` skeletons; PostgreSQL migrations (schema §5); repository layer; structured logs; lint + CI skeleton; `reflow job create` + inspect locally. | Create + inspect a job locally. |

### Phase B — correctness + execution (the core)
| # | Milestone | Deliverables | Exit criterion |
|---|---|---|---|
| **2** | **First connector path** | PostgreSQL reader (keyset pagination; stable key; snapshot/high-water policy; validate permissions/schema); PostgreSQL writer (temp staging + `COPY` + `ON CONFLICT`/append + atomic batch log; `Prepare`; `WriteBatch`; `Reconcile`; `append`/`merge`/`replace-partition`); bounded batches; sample dataset. *No Temporal yet — run activities in-process.* | Move a controlled sample dataset end to end. |
| **3** | **Correctness layer** | Deterministic `batch_id`; idempotent destination strategy; checkpoint `Load`/`Advance` (monotonic + versioned); `needs-reconciliation`; `Reconcile`; retry classification; dry-run `validate` + `plan`; verification (counts/keys); checkpoint only after confirmed write. | Safe retry after ambiguous write outcome. *(subset of release gate)* |
| **4** | **Temporal** | `BackfillWorkflow`; activities `ReadTransformWrite`, checkpoint, verify, reconcile; partition planning; retry policies; timeouts; heartbeats; pause/resume/cancel signals; run-events + audit; workflow registration; worker process; stable workflow IDs; duplicate-start policy; versioning notes. | Kill + restart worker; run recovers correctly. |
| **5** | **Operations** | Full API endpoints; CLI `validate/plan/run/pause/resume/cancel/status/batches/events`; progress (throughput, checkpoint position, recent errors, retries); batch history; audit events; metrics + traces + structured logs; `needs-reconciliation` UX; dry-run; `--output json`. | Engineer can diagnose a failed run via CLI/API. |

### Phase C — packaging + GitOps
| # | Milestone | Deliverables | Exit criterion |
|---|---|---|---|
| **6** | **Packaging** | Dockerfiles (API + worker, separate images); Docker Compose (full local stack + sample data); **Helm chart**; K8s manifests; probes; secrets; PDBs; autoscaling notes; rolling-upgrade notes. | New developer can run locally; cluster install works. |
| **7** | **GitOps** | Argo CD `Application` + overlays dev/staging/prod; Kargo `Project`/`Stage`/promotion pipeline examples; immutable digests; CI publish; smoke + recovery tests in staging; docs runbooks. | Release progresses dev → staging → production. |

### Phase D — ecosystem (only after core is trustworthy)
| # | Milestone | Deliverables | Exit criterion |
|---|---|---|---|
| **8a** | **Dagster adapter** | Small HTTP integration / Dagster resource + op; launch run; receive lifecycle events; materialization reporting; example asset-triggered backfill. | Demonstrate one asset-triggered backfill. |
| **8b** | **DynamoDB** | Connector *or* checkpoint backend behind interface; conditional writes; leases; monotonicity. (Connector vs checkpoint choice per real use case.) | Demonstrate one DynamoDB flow. |

### Suggested first demo (Milestones 2–5 capstone)
Create a PostgreSQL table of customer records → backfill into a second PostgreSQL table with upsert → **kill a worker mid-run** → restart → show run resume **without duplicate logical rows** → show batch timeline + reconciliation + truthful final status + run events.

---

## 13. Repository layout

```
reflow/
  cmd/
    reflow/          # CLI entry point
    reflow-api/      # HTTP API entry point
    reflow-worker/   # Temporal worker entry point
  internal/
    api/             # HTTP handlers, middleware, DTOs; openapi.yaml at api/openapi.yaml
    auth/            # identity + authorization
    jobs/            # job domain + validation
    runs/            # run lifecycle + status
    engine/          # batch planning + execution coordination
    checkpoint/      # checkpoint interface + PostgreSQL impl (DynamoDB later)
    connectors/
      postgres/      # source reader
      postgres/      # source reader + destination writer
      dynamodb/      # later
    storage/postgres/# repositories + migrations
    temporal/        # workflow + activity registration
    events/          # domain events + notifications
    observability/   # logs, metrics, traces
    integrations/dagster/   # Dagster adapter (later)
  api/openapi.yaml
  deployments/
    docker/          # Dockerfiles + compose
    kubernetes/      # kustomize/overlays
    argocd/          # Argo CD Applications
    kargo/           # Kargo promotion configs
  charts/reflow/     # Helm chart
  docs/
    architecture/    # concepts, diagrams
    adr/             # ADR-001 … (source calls this "Decisions to record as ADRs")
    connectors/
    operations/      # runbooks
    development/
  examples/
    postgres-to-postgres/
  tests/             # e2e + fault injection + contract shared tests
  Makefile
```
*(Source gives slightly compacted trees in §8 + §14; merged + normalized here. CLI verb spelling flagged in §8.)*

---

## 14. Open-source + docs strategy

**README must answer immediately:** What painful problem does Reflow solve? Who should use it — and who should not? What does the first end-to-end example do? How do I start locally? What happens after a crash — how does recovery work? What guarantees are made / explicitly **not** made (incl. no generic exactly-once; which retry modes are safe; source consistency; connector limitations)? Which connectors are supported + limitations? How to add a connector / contribute?

**Community:** fast local quickstart + sample data, no cloud account for basic demo · connector SDK + contract tests + contribution guide · real failure-injection examples + ADRs · transparent roadmap · issue templates · newcomer tasks · migration guides + operational runbooks.

**Honest guarantee language:** promise *safe retries* only for tested connector modes; at-least-once + idempotent/reconciled writes; no blanket exactly-once.

---

## 15. Risks & decisions to settle

| Risk / decision | Recommended approach |
|---|---|
| Too many technologies in v1 | Go + PostgreSQL + Temporal + PostgreSQL→PostgreSQL. Rest in later milestones. |
| Temporal + Dagster overlap | Temporal owns run execution; Dagster owns data assets + asset scheduling. |
| False exactly-once claims | Safe retries only for tested idempotency/reconciliation connector modes. |
| DynamoDB added without need | PostgreSQL checkpoints; DynamoDB behind interface when justified. |
| PostgreSQL row-by-row writes | Temporary staging + `COPY` + `ON CONFLICT` inside one transaction. |
| Unstable source pagination | Keyset + stable key + explicit snapshot / high-water-mark. |
| GitOps complexity | Ship examples after local Docker + Helm work. |
| Product scope creep | One reliable source→destination backfill path first. |

### Also settle
- **Consistency model** per connector (snapshot / high-water + CDC / immutable range); mutable-table handling.
- **Write semantics** per job: `append` vs `merge-upsert` vs `replace-partition`; business keys; replay behavior.
- **Batch size / concurrency defaults**; rate limits; backpressure thresholds; memory bounds.
- **Pause / cancel in-flight** semantics; checkpoint advance only after confirmed commit.
- **Retry classes + `needs-reconciliation` UX**; operator workflow for reconciliation.
- **CLI verb set** *(source conflict: §3 `job pause`/`job resume`, §9 `run pause`/`run status`, §9-naming `job plan/run` + `run status/pause`. Choose + freeze.)*
- **Retention** for `batches`, `run_events`, `audit_events`, checkpoints.
- **Auth model** (single-user token first; project-level authz; SSO/RBAC later); secret manager choice.
- **PostgreSQL destination details:** target schema/table, merge keys + unique constraint, `_reflow_batch_log`, transaction isolation, role permissions.
- **PostgreSQL source details:** read-only replica vs primary; transaction isolation; key type + index; `statement_timeout`; permissions (`SELECT`, `REPLICATION`?); logical replication only if CDC chosen.
- **Temporal versioning** strategy + namespace + task queues + worker versioning; search attributes for run queries *(my additions)*.
- **Module path + license + project name** *(working name "Reflow"; confirm)*.
- Source footer: validate connector behavior, cloud limits, Temporal/Dagster integration details, K8s choices against actual versions + operating environments.

---

## 16. Final build recommendation

Build Reflow as a **focused, reliable data backfill and recovery tool.** Don't start by showcasing every technology. **Start with a real failure scenario; build the smallest system that handles it correctly.**

**First vertical slice:**
`Go CLI/API → PostgreSQL source → Temporal workflow → Go worker → PostgreSQL transactional destination → PostgreSQL run metadata + checkpoint → crash-and-retry test`

**After the slice:** Kubernetes packaging → Argo CD + Kargo release automation → Dagster when an asset-aware team's benefit can be shown → DynamoDB when a partitioned checkpoint / coordination need is real.

**Definition of done for MVP:** Reflow can reliably move a large dataset, survive an ambiguous destination response, recover after worker termination, and tell an engineer *exactly what happened.* Everything else strengthens the core promise; nothing else belongs in v1.

---

## 17. My concrete first actions (what I would do first, in order)

1. **Milestone 0 contract document** (short): run lifecycle; batch protocol; consistency model; write semantics; CLI verbs (freeze); error taxonomy; ADRs 1–7.
2. `git init`; `go mod init <module>`; scaffold `cmd/`, `internal/`, `Makefile`, `.gitignore`, `.golangci.yml`, GitHub Actions CI (`go test ./...`, `go vet`, `-race`, `govulncheck`, image scan later).
3. `docker-compose.yml`: PostgreSQL + Temporal + API + worker; sample dataset; `.env.example` (no real secrets); `make dev`.
4. PostgreSQL migrations for §5; repository skeleton + unit tests.
5. CLI skeleton + API skeleton; `job create` + `job list/show` against PostgreSQL; `connection add` storing `secret_ref` + non-secret config.
6. Then proceed Milestone 2 (connectors) → 3 (correctness) → 4 (Temporal) exactly per Phase B, with the **release-gate test** wired in CI from Milestone 3, not bolted on at the end.

### What I need from you to proceed past planning
- Confirmation to start (scaffold repo + Milestone 0 contract), or adjustments to scope/order.
- **Module path + repo name**; license choice; Go version pin.
- **PostgreSQL destination**: target schema/table, merge keys + unique constraint, role permissions; chosen write semantics for first job (recommend `merge-upsert` on a business key, or `append` + batch-log replay protection).
- **PostgreSQL source**: version, read-only vs primary, sample schema + stable key + approximate row count; any mutable/updating columns; row volume per run.
- **Temporal**: use `temporal server start-dev` locally, or existing cluster; namespace.
- Secret manager preference (env vars for local; Vault / AWS Secrets Manager / GCP SM / k8s Secrets→external for prod).
- Sample "customer records" dataset or permission to generate one.
- Whether to keep first phase **offline**. *(Resolved: the first slice runs fully locally against PostgreSQL; no cloud account required.)*

### What I have verified on this machine
- `go version go1.26.8`, `docker` client + server (29.8.2) responding, `git`, `make`. `kubectl`, `helm`, `kind`, `temporal` CLI not installed. Workspace `/home/halxdocs/Desktop/reflow` is empty. *(Source PDF read in full via `pdftotext`; model cannot ingest PDFs directly.)*

---

## Appendix — source map

| Source section | Covered in |
|---|---|
| 1 Executive summary | §0, §1 |
| 2 Scope / non-goals / naming | §1 |
| 3 Core user journey + CLI | §1, §8 |
| 4 Reference architecture + boundary | §3 |
| 5.1 Go | §4; repo §13 |
| 5.2 Kubernetes | §3, §10 |
| 5.3 Temporal | §4; workflow §12; invariants §2 |
| 5.4 Dagster | §4; boundary §2.13 |
| 5.5 PostgreSQL | §4, §5, §6 |
| 5.6 DynamoDB | §4 (later) |
| 5.7 PostgreSQL destination | §4; writes §2; destination row §15 |
| 5.8 Argo CD | §4, §10 |
| 5.9 Kargo | §4, §10; boundary §2.14 |
| 6 Data correctness | §2, §6; release gate §6; failures §6 |
| 7 Initial data model | §5 |
| 8 Go org + interfaces | §3, §7, §13 |
| 9 API + CLI | §8 |
| 10 Security / reliability / observability | §9; invariants §2.12, §2.15 |
| 11 Deployment + release | §10 |
| 12 Testing | §11 |
| 13 MVP plan + first demo | §12; demo §12 |
| 14 Repo + docs + OSS | §13, §14 |
| 15 Risks + ADRs | §15; ADRs §10 |
| 16 Final recommendation | §16 |
