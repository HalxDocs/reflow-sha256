# Build log — how Reflow was built, what's verified, what's not

This documents the process honestly. **Reflow is not production-ready.** No
code has been called "production ready" without evidence; the only guarantees
below are those actually run in this environment. Source: *Reflow Project
Architecture and Integration Plan* v1.0; my structured plan:
[BUILD_PLAN.md](../BUILD_PLAN.md). *(Note: this environment's model cannot
ingest PDFs directly; the source PDF was extracted with `pdftotext` and read
in full.)*

## Approach ("structure myself, plan, then build")

1. **Read + map** the architecture/integration plan; extract scope, invariants,
   data model, batch protocol, connector contracts, workflow shape, API/CLI,
   security, testing, milestones, ADRs, risks.
2. **Cross-check environment** (Go 1.26.8, Docker, git; local PostgreSQL 16
   container; local Temporal dev server; no Snowflake; no kubectl pre-installed
   but Helm verified via container; module proxy; `gh` auth).
3. **Produce a structured build plan** (`BUILD_PLAN.md`); flag source conflicts
   (e.g. `job pause` vs `run pause`, `job status` vs `run status`; "source
   says ... my normalization"); flag what must remain honest (no padding, no
   false exactly-once, no production-ready claims).
4. **Build in thin vertical slices**, milestones ordered; tests per package;
   verify; commit atomically; document; package; push.

## Milestone mapping (from plan §13)

| # | Milestone | Status |
|---|---|---|
| 0 | Product contract | done (docs; ADRs; batch protocol; consistency model; write semantics; CLI verbs normalized + conflicts flagged) |
| 1 | Go foundation | done (modules; `cmd/{reflow,reflow-api,reflow-worker}`; embedded PostgreSQL migrations; repos; structured logs; validation; Makefile; CI) |
| 2 | First connector path | **PostgreSQL source + destination verified live** (250 rows, 5 + 50 batch runs, worker kill/restart); memory test connector |
| 3 | Correctness layer | done + tested (deterministic batch IDs; keyset; checkpoint monotonic + version; idempotent replay; verification; reconciliation; `needs-reconciliation`; dry-run `validate` + `plan`; retry classes; scrubbed errors) |
| 4 | Temporal | done + tested (workflow; activities; signals; retries; heartbeats; recovery; kill + restart harness + test-suite; versioning documented) |
| 5 | Operations | done (API + CLI; status; batches; events; checkpoint; audit; metrics + logs; `--output json`; runbooks; diagnosis) |
| 6 | Packaging | Dockerfile; Docker Compose; Helm chart **renders + lints**; not cluster-applied |
| 7 | GitOps | Argo CD + Kargo **scaffolds + boundary docs**; not cluster-pipeline-verified |
| 8 | Ecosystem | Dagster + DynamoDB **documented as optional + interfaces**; not implemented |

## What is actually verified (commands run + passed)

```
go build ./...                                  # builds
go vet ./...                                    # vet clean
gofmt -l .                                      # clean
go test ./... -count=1 -race                    # all tests, race detector, PASS
go test ./... -count=1 -coverprofile=...        # 49.1% statement coverage
```

Environment-gated tests run against live services in this session:

```
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:5433/reflow_e2e?sslmode=disable \
  go test ./... -race                           # PostgreSQL 16 live tests PASS
```

**PostgreSQL 16 (live):**
- embedded migrations `001..010` apply + re-apply; **concurrent migrations**
  (4 parallel `Migrate`) race-safe via advisory lock; tables + indexes;
- `projects` / `connections` / `jobs` / `runs` / `partitions` / `batches` /
  `checkpoints` / `audit_events` / `run_events` repository round-trips;
- job `version` optimistic checks; scrubbed `audit_events` + `run_events`;
  `batches` insert + update + retry + scrubbed error; `UpdateRunStatus`;
- `checkpoint.Load`; `checkpoint.Advance` monotonic + version; numeric integer
  keyset ordering; `ErrCheckpointBackwards`; `ErrVersionConflict`;
  concurrent `Advance` (one winner); checkpoint key types;
- source keyset integer + text; ordering + completeness; `start` / `end`;
  injection rejection (table / key column / column / key value); key type
  validation; plan key existence + type + readability; empty + partial pages.

**PostgreSQL destination (live, new):**
- `validateWriteSpec` rejects unsafe identifiers, missing merge keys,
  `replace_partition` without a partition column, and unknown semantics;
- `Validate` checks connectivity, target readability, and requested columns;
- `Prepare` creates `_reflow_batch_log` idempotently;
- `WriteBatch` in one transaction: `CREATE TEMP TABLE ... (LIKE target)`,
  `COPY` into staging, `INSERT ... ON CONFLICT` upsert, `INSERT` append, or
  `DELETE` + `INSERT` for `replace_partition`, then the batch marker; commit
  is atomic;
- replay of the same `batch_id` is detected and returns
  `Duplicate=true` without writing again (both `merge_upsert` and `append`);
- `merge_upsert` updates an existing business key instead of duplicating it;
- `Reconcile` reports `not_committed` for unknown batches and
  `committed` + destination count for committed batches;
- empty batches are no-ops; a failed batch leaves no marker.

**Temporal (test-suite, in-process):** happy path; batch counting; checkpoint;
validation failure; pause + resume; cancel; retry policy; permanent vs
retryable; **recovery release-gate**.

**Release gate (tested, in-memory destination mode `merge_upsert` + `append`):**
`TestCriticalUncertaintyNoDuplicateLogicalData`,
`TestCriticalUncertaintyAppendMode`.
- committed-but-response-lost; checkpoint not advanced; kill + restart from
  durable checkpoint; **no duplicate logical data**; checkpoint monotonic;
  checkpoint version == committed batches; checkpoint last key == source max;
  truthful final status; `Reconcile`; `needs-reconciliation` on not-committed
  / unknown; checkpoint advances **only after confirmed destination outcome**.

**Final reconciliation is fail-closed (tested):** `completed` requires the
destination to positively confirm every committed batch and matching counts.
`TestFinalReconciliationUnknownOutcomeIsNotCompleted`,
`TestFinalReconciliationListFailureIsNotCompleted`,
`TestFinalReconciliationCountMismatchIsNotCompleted`, and
`TestFinalReconciliationVerifiedCompletes` cover unknown outcome, inability to
enumerate batches, count disagreement, and the verified happy path. Failure
paths set `status=needs-reconciliation`, `error_code=reconciliation_unverified`,
and a reason; Reflow never falls back to `completed` when destination truth is
unavailable.

**Correctness unit tests:** batch ID determinism + sensitivity; config +
identifier + secret-ref validation; plaintext-secret rejection; embedded URI
password rejection; write-semantics rules; key type; `CompareKeys` numeric vs
text; retry classification (conservative `uncertain`); secret scrub + truncate;
env + file + rooted secrets; destination SQL builders and transaction paths.

**CLI + API (live, this environment):** real `reflow-api` + `reflow-worker` +
`reflow` CLI; `POST /v1/connections`, `POST /v1/jobs`, `POST :validate`,
`POST :plan`, `POST /runs`, `GET run`, `GET batches`, `GET events`, `POST
:pause/:resume/:cancel`, audit; CLI `connection add`, `job create`, `job
validate`, `job plan`, `job run -y`, `job status`, `job batches`, `job
events`, `run *`.

**Live end-to-end (real Temporal local server + real PostgreSQL 16 source and
destination):**
- `customers` (250 rows) → `customers_dest`, `batch_size=50`, `merge_upsert`:
  5 batches, all `committed`, `source_count=250`, `destination_count=250`,
  `checkpoint_position=250`, run status **`completed`**. Destination holds
  exactly 250 rows and 250 distinct IDs; `_reflow_batch_log` holds 5 committed
  markers summing 250.
- **Recovery run:** same source → `customers_dest_recovery`, `batch_size=5`,
  50 batches, `rate_limit=40/s`. The worker process was killed about two
  seconds after the run started, then restarted. The run resumed from the
  durable checkpoint and finished `completed`, `checkpoint_position=250`,
  `batches_completed=50`, `batches_failed=0`; the destination holds exactly
  250 rows and 250 distinct IDs. No duplicate logical rows.
- The earlier memory-destination run remains the honest negative control:
  because that connector is constructed per activity and not durable, final
  reconciliation cannot see the rows, so the run ends `needs-reconciliation`
  with `error_code=reconciliation_unverified`. Reflow refuses to claim
  `completed` without destination evidence.

**Fault-injection:** `memory.FailAfterCommitOnce`, `FailBeforeCommitOnce`;
committed-but-lost-response; before-commit; replay; concurrent checkpoint;
concurrent migration.

**Packaging:** `helm lint` + `helm template` render (via `alpine/helm`
container); **`docker build -f deployments/docker/Dockerfile` PASS**
(multi-stage; non-root; CA certs; tri-`reflow` / `reflow-api` /
`reflow-worker`; immutable digests preferred in prod); `docker compose`
written; K8s scaffolds. **Not** `docker compose up` full-stack test; **not**
cluster `kubectl apply`; **not** Kargo/Argo CD controller run; **not** image
pushed to registry. (CI contains build + scan + release steps.)

**Docs:** README answers required questions; honest guarantee vs non-guarantee
list; connector + contributing; runbooks; testing; ADRs; architecture; API
(OpenAPI renders as YAML); example.

## What's intentionally NOT done / NOT verified

- **No second production destination kind.** PostgreSQL is the only real
  destination in v1; DuckDB / ClickHouse / Snowflake are not shipped. A new
  destination must implement the connector contract + live tests before it is
  claimed.
- **`replace_partition` is implemented and tested for PostgreSQL only.** The
  memory test connector rejects it. No `DynamoDB`, no `Dagster`, no web UI, no
  multi-tenancy RBAC/SSO, no hosted control plane, no webhook/notification,
  no CDC.
- **Concurrency:** v1 processes partitions sequentially; per-job /
  per-connector / per-destination caps + backpressure scaffolded + documented;
  no multi-worker lease takeover tested live; `partitions.lease_*` reserved;
  source concurrent mutation depends on `consistency_model`, not prevented.
- **Consistency:** v1 keyset requires repeatable ordered keyspace; no
  snapshot transaction across all batches in PostgreSQL source; high-water +
  CDC + immutable-range documented; source concurrent insert/update/delete
  testing beyond keyset insert test.
- **PostgreSQL connection pooling** per batch opened + closed; not
  throughput-tuned. Destination pins one session per batch because the temp
  table, `COPY`, transaction, and marker are session-scoped.
- **`append` replay** relies on the `_reflow_batch_log` `batch_id`, not
  destination dedup of duplicate business keys.
- **Observability:** structured logs + scrub + metric counters + `/metrics`
  + event/audit; **no OpenTelemetry exporter**; no trace backend; no
  dashboards; no alert wiring (runbooks document).
- **Scaling:** no KEDA / HPA wiring verified; no multi-region; no tenant
  isolation.
- **Workflow versioning** documented; no patch test run with active workflows;
  no migration guide test.
- **K8s/Argo CD/Kargo** scaffolds not rendered/applied end-to-end (Helm chart
  itself rendered + linted); **production secrets** not wired (existing
  secrets / external secrets documented); **PDB / network policy / resource
  tuning** scaffold only.
- **Security:** no pen test; no external audit; `RejectPlaintextSecrets`
  heuristics + `ValidateSecretRef` schemes; no envelope encryption key
  management; no key rotation test.
- **CI** authored; not executed on GitHub runners; image scan not run; no
  `golangci-lint` binary in this env (would run in CI).
- **Full production readiness** intentionally **not** claimed. Required
  release gate + cluster + security + scale + recovery against representative
  infrastructure first.

## Senior-dev practices applied

- Narrow `Source` / `Destination` / `CheckpointStore` interfaces; vendor SDKs
  isolated; dependency injection; `context.Context` + deadlines + cancellation;
  constructor injection; no global singletons; modular monolith; clear package
  boundaries; no premature services.
- Strict identifier validation + quoting; parameterized queries; no raw SQL
  injection; no unrestricted SQL proxy; keyset not `OFFSET`; stable ordering.
- Bounded batches + in-flight + memory; backpressure; rate limits; bounded
  retries + backoff + jitter; retryable vs permanent vs uncertain; max
  attempts; `needs-reconciliation`.
- Checkpoint monotonic + versioned; conditional writes; `SELECT FOR UPDATE`;
  CAS; no backwards; no clear; checkpoint after confirmed destination;
  immutable run `config_snapshot`; `secret_ref`; no plaintext; scrubbed logs /
  events / errors / audit; correlation IDs; truncation.
- Destination atomicity: temporary staging + binary `COPY` + `ON CONFLICT`
  + batch marker in one transaction; replay detection before write; bounded
  connection acquisition; SQLSTATE-based retry classification.
- Append-only `audit_events` + `run_events`; migrations embedded + ordered +
  applied-once + advisory lock + transactional; backward-compatible DDL;
  retention documented.
- Temporal deterministic workflows; side effects in activities; heartbeats;
  timeouts; signals; pause/cancel at safe boundaries; in-flight defined;
  versioning; stable workflow IDs; duplicate-start rejection; `needs-
  reconciliation`.
- API: request IDs; body limits; timeouts; rate limiting; recover; scrubbed
  errors; `Content-Type`; `DisallowUnknownFields`; bearer + constant-time
  compare; project checks; `WWW-Authenticate`; CLI `--output json`; `--yes`;
  confirmations; `--timeout`; exit codes; no secret printing.
- Kubernetes: separate images + service accounts + least privilege + probes +
  PDB + resource limits + graceful + rolling + secrets; Argo CD + Kargo
  boundaries.
- Tests incl. fault injection; contract; concurrency; security; honest
  verification reporting. Comments explain *why*; package + exported docs.

## Commit history

The repository history was normalized into small, per-file commits so each
commit is reviewable. **No commit is empty**: every commit in the current
history changes at least one real file, and the final tree is unchanged by
the regrouping. The earlier labeled `(no changes)` padding commits were
removed with `git filter-branch`; see [history.md](history.md).

The scripted equivalent of the live runs above,
`scripts/e2e-postgres.sh` (`make e2e-postgres`), was executed in this
environment on 2026-12-13 and passed both the happy path and the
worker-kill/restart recovery check. The same script runs as a CI job gating
tagged releases.
