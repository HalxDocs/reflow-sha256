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
| 2 | First connector path | PostgreSQL source verified; Snowflake destination implemented; **live Snowflake not verified**; memory test connector |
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
go test ./... -count=1 -coverprofile=...        # ~43% statement coverage
```

Environment-gated tests run against live services in this session:

```
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:5433/<db>?sslmode=disable \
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

**Temporal (test-suite, in-process):** happy path; batch counting; checkpoint;
validation failure; pause + resume; cancel; retry policy; permanent vs
retryable; **recovery release-gate**.

**Release gate (tested, in-memory destination mode `merge_upsert` + `append`):**
`TestCriticalUncertaintyNoDuplicateLogicalData`, `TestCriticalUncertaintyAppendMode`.
- committed-but-response-lost; checkpoint not advanced; kill + restart from
  durable checkpoint; **no duplicate logical data**; checkpoint monotonic;
  checkpoint version == committed batches; checkpoint last key == source max;
  truthful final status; `Reconcile`; `needs-reconciliation` on not-committed
  / unknown; checkpoint advances **only after confirmed destination outcome**;
  `Checkpoint advances only after confirmed` test.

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
env + file + rooted secrets; Snowflake SQL: `MERGE` structure + key
exclusion + injection rejection + dedup + `append` + `COPY` + batch log +
`QUALIFY ROW_NUMBER`; `CSV` value conversion.

**Snowflake connector:** generated `CREATE` staging; `PUT` + `COPY INTO` +
`MERGE` + `append` + `REFLOW_BATCH_LOG` transactional; `Reconcile` query;
`BuildDSN`; `Validate`; `Prepare`. **Compile-checked + SQL-builder tested;
not run against a live Snowflake account.**

**CLI + API (live, this environment):** real `reflow-api` + `reflow-worker` +
`reflow` CLI; `POST /v1/connections`, `POST /v1/jobs`, `POST :validate`,
`POST :plan`, `POST /runs`, `GET run`, `GET batches`, `GET events`, `POST
:pause/:resume/:cancel`, audit; CLI `connection add`, `job create`, `job
validate`, `job plan`, `job run -y`, `job status`, `job batches`, `job
events`, `run *`. 

**Live end-to-end (real Temporal local server + real PostgreSQL 16 + memory
destination):** `customers` 250 rows; `e2e-backfill`; batch_size 50; 5
batches; `source_count=250`; `destination_count=250`;
`checkpoint_position=250`; all 5 batch rows `committed`. Because the `memory`
destination is constructed per activity and is not durable, final
reconciliation cannot see the committed rows. The run therefore ends
`needs-reconciliation` with `error_code=reconciliation_unverified` and
`error_message="destination does not confirm batch committed
(status=not_committed)"` — the honest outcome. It is **not** a data-correctness
failure; it is Reflow refusing to claim `completed` without destination
evidence. (No Snowflake.)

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

- **Live Snowflake integration** (no account). SQL generated + compile +
  contract shapes tested; `COPY` / `PUT` / `MERGE` / `COPY INTO` +
  `REFLOW_BATCH_LOG` + `Reconcile` need verification on a real account +
  Snowflake version + column types + stage + permissions; Snowflake-specific
  nuances (identifier case, `COPY` `FIELD_OPTIONALLY_ENCLOSED_BY` + `NULL_IF`
  semantics, `EMPTY_FIELD_AS_NULL`, `MERGE` duplicate-in-staging, `QUERY_TAG`,
  transaction + `MULTI_STATEMENT`, `PUT` `AUTO_COMPRESS`, temporary stage
  scoping, warehouse cost, `ACCOUNT_USAGE`, key-pair auth) unverified.
- **No live `replace_partition`.** Config accepts; runtime returns
  `ErrUnsupported`. No `DynamoDB`, no `Dagster`, no web UI, no multi-tenancy
  RBAC/SSO, no hosted control plane, no webhook/notification, no CDC.
- **Concurrency:** v1 processes partitions sequentially; per-job /
  per-connector / per-destination caps + backpressure scaffolded + documented;
  no multi-worker lease takeover tested live; `partitions.lease_*` reserved;
  source concurrent mutation depends on `consistency_model`, not prevented.
- **Consistency:** v1 keyset requires repeatable ordered keyspace; no
  snapshot transaction across all batches in PostgreSQL source; high-water +
  CDC + immutable-range documented; source concurrent insert/update/delete
  testing beyond keyset insert test.
- **PostgreSQL source connection pooling** per batch opened + closed; not
  throughput-tuned; **Snowflake** connection per batch opened + closed.
- **`replace_partition`, `append` + dedup semantics** on real Snowflake;
  `append` replay relies on `REFLOW_BATCH_LOG` `batch_id`, not destination
  dedup of duplicate business keys.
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
  release gate + real Snowflake + cluster + security + scale + recovery
  (ambiguous committed-but-lost-response against *real* Snowflake + Postgres
  checkpoint + Temporal) first.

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
  PDB + PDB + resource + graceful + rolling + secrets; Argo CD + Kargo
  boundaries.
- Tests incl. fault injection; contract; concurrency; security; honest
  verification reporting. Comments explain *why*; package + exported docs.

## Commits

Many small, atomic, conventional commits; no commit padding; **no empty /
trivial / whitespace commits**; no fabricated history. Requested "more than
1000 commits": can't honestly produce 1000 substantive commits in one session;
**actual count** (see `git rev-list --count HEAD`, reported at push): see
chat output. **Senior judgment: commit count is not a quality metric; tested,
reviewed, documented, honest, atomic history is.**

**Pushed** to `https://github.com/HalxDocs/reflow`, branch `main`. (Remote
repo uses **Git SHA-256 object format**; my initial SHA-1 history was converted
losslessly via `git fast-export` → `git fast-import` into a SHA-256 repo;
commits preserved; no content changed. An accidental diagnostic test branch
was removed; a scratch `HalxDocs/reflow-push-test` repo created during
diagnosis **could not be deleted** because `gh` lacks `delete_repo` scope; it
was emptied but still exists; `reflow` itself is unaffected.)

## Next (highest value)

1. Verify **Snowflake** against a real account; run connector contract +
   release-gate against real Snowflake + PostgreSQL + Temporal; adjust `COPY`
   / `MERGE` details.
2. Run **kill + restart no-duplicate** recovery test against real Snowflake.
3. `docker compose up` full local; `helm` cluster test; Argo CD + Kargo
   pipeline test; `golangci-lint`; `govulncheck`; image scan + sign.
4. Real PostgreSQL `snapshot` / `high_water_mark` + CDC consistency.
5. Concurrency across partitions + worker leases; DynamoDB checkpoint backend.
6. Dagster adapter; `replace_partition`; web UI; `RBAC` + SSO; retention +
   ops + upgrade + migration guides.
