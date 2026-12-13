# Reflow

**Reliable data backfills, migrations and recovery for modern infrastructure.**

Reflow is an open-source, self-hostable data-operations platform. Its promise:
*every long-running data operation is observable, recoverable, and safe to run
again.* It runs large backfills, migrations and repairs as managed runs with
bounded batches, durable checkpoints, safe retries, reconciliation, rate
limits, backpressure, and a complete audit trail.

> **Status: early development. Not production-ready.** The core correctness
> layer (deterministic batch IDs, keyset pagination, checkpointed recovery,
> idempotent replay, reconciliation, pause/resume/cancel, audit + events) is
> implemented and tested. The PostgreSQL source **and destination** are
> verified against a live PostgreSQL 16 instance, including a worker kill +
> restart during a 50-batch run with no duplicate rows. See
> [docs/build-log.md](docs/build-log.md) for exactly what is verified and
> what is not.

---

## What painful problem does Reflow solve?

A script that processes ten million records may fail after processing six
million. The team then has to determine which records reached the destination,
whether retrying causes duplicates, whether the source changed during the run,
and how to resume safely.

Reflow turns this into a managed operation:

```
script + hope  →  reflow job run customer-backfill
```

with a defined run, deterministic batches, durable workflow state, idempotent
writes (where the connector supports them), checkpointed resume, reconciliation
of uncertain outcomes, and an audit trail of what completed, what failed, and
what remains. Retries are *safe*, not magically exactly-once.

## Who should use it — and who should not?

**Good fit**
- Backend engineers moving or repairing production data without one-off
  unresumable scripts.
- Data engineers running controlled backfills, coordinated with data assets
  (Dagster integration planned).
- Platform engineers operating repeatable jobs on Kubernetes with GitOps.
- Small teams needing operational safety without a bespoke internal platform.

**Not a fit (yet)**
- Teams needing a general-purpose ETL/ELT engine or Dagster replacement.
- Arbitrary schema-migration automation for every schema change.
- Anyone promised automatic exactly-once across arbitrary external systems.
- Simple one-off copies that don't need recoverability.

## What does the first end-to-end example do?

[examples/postgres-to-postgres](examples/postgres-to-postgres): backfill a
PostgreSQL `customers` table into a second PostgreSQL table with
`merge_upsert`, in bounded batches; kill a worker; restart; show the run resume
without duplicate logical rows; show the batch timeline + reconciliation +
truthful final status.

## How do I start locally?

Requirements: Go 1.26+, Docker, `git`. **No cloud account or paid service is
needed** — source and destination are both local PostgreSQL 16.

```bash
git clone https://github.com/HalxDocs/reflow
cd reflow
cp .env.example .env

docker compose up -d postgres temporal
make build

# create + inspect a job
./bin/reflow init
./bin/reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN --mode dsn
./bin/reflow connection add postgres --name dest-db   --secret-ref env://DESTINATION_DB_DSN --mode dsn

./bin/reflow job create customer-backfill \
    --source-connection source-db --destination-connection dest-db \
    --source-table customers --destination-table customers_dest \
    --key-column id --key-type integer \
    --merge-keys id --write-semantics merge_upsert --batch-size 1000

./bin/reflow job validate customer-backfill
./bin/reflow job plan    customer-backfill
./bin/reflow job run     customer-backfill --yes
./bin/reflow job status  customer-backfill
./bin/reflow job batches customer-backfill
./bin/reflow job events  customer-backfill
```

Run API + worker + CLI. `docker compose up` runs everything. Local quickstart
requires no secrets in Git; `.env` is git-ignored.

## How does Reflow recover after a crash?

1. **Batches are bounded, ordered, repeatable, and deterministically named.**
   `batch_id = sha256(run_id | partition_id | start_key | start_valid |
   end_key)`. Retries reuse the same ID.
2. **Source ordering uses keyset pagination** on a stable unique key; no naive
   `OFFSET`. Checkpoint = `last_committed_key`, monotonic + versioned.
3. **At-least-once execution.** A batch may be delivered again after ambiguous
   failure. Retries are safe only because supported destination writes are
   **idempotent or reconcilable**: `append` + batch marker, `merge_upsert` on
   stable business keys, and an atomic destination write + batch-log marker in
   one PostgreSQL transaction.
4. **Checkpoint advances only after confirmed destination outcome.** Order:
   read → transform → staged write → verify → advance checkpoint → mark
   committed. Uncertain outcomes go to `needs-reconciliation`, not silent
   retry or silent success.
5. **Reconciliation.** Batch log + destination counts + per-batch + final
   reconciliation. A run is `completed` **only** when the destination
   positively confirms every batch this run believes it committed. If Reflow
   cannot list the batches, cannot query the destination, gets an unknown /
   non-committed outcome, or sees a row-count disagreement, the run is
   `needs-reconciliation` — never a truthful-sounding `completed`.
6. **Temporal recovery.** Runs are Temporal workflows; killing API/workers
   mid-run doesn't lose state; workers restart, in-flight activities retry
   safely, pause/resume/cancel retain checkpoints. Duplicate starts rejected.
7. **Operator visibility.** `status`, `batches`, `events`, `audit`, metrics,
   traces; stalled-run + repeated-failure + checkpoint-not-advancing alerts.

Full detail: [docs/architecture/batch-protocol.md](docs/architecture/batch-protocol.md).

## What guarantees are made — and not made?

**Made (for supported connector modes with tested semantics)**
- Bounded, ordered, resumable batching; durable per-partition checkpoints;
  monotonic + versioned checkpoint advancement.
- Deterministic batch IDs; safe retried attempts; no duplicate logical records
  for tested `merge_upsert` / `append` + replay modes.
- `append`, `merge_upsert`, and `replace_partition` semantics on PostgreSQL.
  `replace_partition` deletes the staged batch's partition values and inserts
  the batch in the same transaction; the memory test connector rejects it.
- Pause / resume / cancel; immutable run configuration snapshots; audit +
  event history; scrubbed secrets + logs; run/partition/batch correlation.
- Backpressure + bounded concurrency; retryable vs permanent errors; exponential
  backoff + jitter; max attempts; `needs-reconciliation`.
- PostgreSQL source reads and transactional PostgreSQL destination writes,
  including replay detection and `Reconcile`.

**Not made**
- **No automatic exactly-once across arbitrary external systems.** At-least-once
  is the baseline; exactly-once can't be promised generically. Only
  connector-specific tested idempotency + reconciliation make retries safe.
- No guarantee against source records changing during a run; choose a
  **consistency model**: `immutable_range`, `snapshot`, `high_water_mark`.
- No arbitrary schema evolution; source/destination schemas must be compatible.
- No raw unrestricted SQL proxy; identifiers are validated + quoted; only
  configured sources/destinations + bounded keyset reads.
- DynamoDB, Dagster, multi-tenant RBAC/SSO, hosted control plane, web UI:
  planned, not in v1.
- Nothing in Reflow reads or sends data except the configured source /
  destination / secret refs a job requires.

## Supported connectors (v1)

| Connector | Role | Status |
|---|---|---|
| PostgreSQL | source | keyset reader; integer + text keys; schema/permission checks; tested against PostgreSQL 16 |
| PostgreSQL | destination | transactional staging + `INSERT ... ON CONFLICT` upsert, append, or `replace_partition`; atomic batch-log marker; replay detection + `Reconcile`; verified live including kill/restart |
| memory | test/demo | in-memory source + idempotent destination + fault injection |
| DynamoDB | source/dest + checkpoint | planned (milestone 8), behind interfaces |
| Dagster | asset integration | planned (milestone 8); Reflow owns execution status, Dagster reflects it |

**Connector contract + contributing a connector:**
[docs/connectors](docs/connectors). **CLI + API reference:**
`reflow --help`, `api/openapi.yaml`.

## Architecture

Modular Go monolith; clear package boundaries; narrow interfaces injected at
startup; separate `reflow`, `reflow-api`, `reflow-worker` binaries; separate
container images; PostgreSQL system-of-record + checkpoints; Temporal durable
execution; Kubernetes runtime; Docker Compose local; Helm + Argo CD + Kargo
for releases (scaffolds; not cluster-verified in this environment).

See [docs/architecture](docs/architecture), [docs/adr](docs/adr).

## Deployment

- **Local:** Docker Compose + `make dev`.
- **Kubernetes:** Helm chart `charts/reflow` (scaffold; verify per cluster);
  separate API/worker Deployments + service accounts; probes; PDBs; secrets
  via external secret manager; rolling upgrades with Temporal workflow
  versioning; Temporal + production DBs external by default.
- **Releases:** immutable image digests; CI test/build/scan/publish;
  **Argo CD** reconciles; **Kargo** promotes dev → staging → production with
  smoke + recovery tests + human gate. Kargo promotes *software releases*,
  never customer backfills. **Application release promotion ≠ data-operation
  promotion.**

## Testing

```bash
make test              # unit + contract
make test-race
make test-postgres     # live PostgreSQL (TEST_POSTGRES_DSN)
make test-temporal     # Temporal test-suite (in-process; local server for e2e)
```

**Release gate:** `TestCriticalUncertaintyNoDuplicateLogicalData` simulates a
destination write that succeeds while the worker loses the response; proves
retry creates no duplicate logical data; proves truthful final status. The
PostgreSQL destination also has live replay + reconciliation tests, and a
50-batch worker kill/restart run completed at exactly 250 rows. Full
fault-injection + recovery scenarios in
[docs/development/testing.md](docs/development/testing.md).

## Documentation

Full documentation index: [docs/README.md](docs/README.md). Highlights:

- [Architecture](docs/architecture) — batch protocol, data model, checkpoint
  protocol, error model.
- [Connectors](docs/connectors) — contracts, PostgreSQL destination, how to
  write a connector.
- [Operations](docs/operations) — configuration, runbooks, troubleshooting.
- [Local development](docs/development/local-development.md) and
  [testing](docs/development/testing.md).
- [Threat model](docs/security/threat-model.md),
  [release checklist](docs/release-checklist.md),
  [changelog](CHANGELOG.md), [build log](docs/build-log.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Architecture Decision Records in
[docs/adr](docs/adr). Security policy in [SECURITY.md](SECURITY.md).
Roadmap in [docs/build-log.md](docs/build-log.md).

## Security baseline

- No plaintext credentials in job config, logs, CLI history, Git. `secret_ref`
  (`env://VAR`, `file:///path`, Vault / cloud secret manager refs); external
  secrets; least-privilege roles; short-lived cloud credentials; TLS;
  encryption at rest; project-level authorization; server-side checks; redacted
  SQL params + connector errors + payloads; audit; query constraints. Report
  vulnerabilities per [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE). (Chosen as a permissive OSS default; maintainer may relicense.)

## Source plan

Built from the *Reflow Project Architecture and Integration Plan* v1.0
(Dec 2026); my structured build plan is in [BUILD_PLAN.md](BUILD_PLAN.md).
Note: this environment's model cannot ingest PDFs; the source document was
extracted and read.
