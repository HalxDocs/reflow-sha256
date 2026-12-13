<div align="center">

# Reflow

**Reliable data backfills, migrations, and recovery — safe to run again.**

Bounded batches · durable checkpoints · idempotent writes · truthful status

[![CI](https://github.com/HalxDocs/reflow/actions/workflows/ci.yml/badge.svg)](https://github.com/HalxDocs/reflow/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/github/license/HalxDocs/reflow)](LICENSE)
[![Last commit](https://img.shields.io/github/last-commit/HalxDocs/reflow)](https://github.com/HalxDocs/reflow/commits)

![A 250-row PostgreSQL backfill completing through the Reflow CLI](docs/assets/screenshot-backfill.png)

*A real run: 250 source rows → 5 committed batches → `status=completed`, checkpoint at 250, destination verified with `psql`.*

</div>

> **Status: early development. Not production-ready.** The core correctness
> layer — deterministic batch IDs, keyset pagination, checkpointed recovery,
> idempotent replay, fail-closed reconciliation — is implemented and verified
> against live PostgreSQL 16 + Temporal (see [verification](#verified-behavior)
> below). Cluster/GitOps deployment is scaffolded but not yet cluster-verified.
> [docs/build-log.md](docs/build-log.md) states exactly what is and is not proven.

## The problem

A script that processes ten million records may fail after six million. Then
someone must figure out which records reached the destination, whether
retrying duplicates them, whether the source changed underneath, and how to
resume safely.

Reflow turns that script into a managed operation: a defined **job**, durable
**runs**, deterministic **batches**, checkpoints that advance only after the
destination confirms a write, and a final status you can trust — `completed`
means the destination proved it, otherwise the run says
`needs-reconciliation` instead of lying.

## Quickstart (local, no cloud account)

Requirements: Go 1.26+, Docker, `git`. Source and destination are both local
PostgreSQL — no paid service is involved.

```bash
git clone https://github.com/HalxDocs/reflow
cd reflow
cp .env.example .env

docker compose up -d postgres temporal   # PostgreSQL 16 + Temporal dev server
make build-only

export SOURCE_DB_DSN='postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable'
export DESTINATION_DB_DSN="$SOURCE_DB_DSN"

./bin/reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN
./bin/reflow connection add postgres --name dest-db   --secret-ref env://DESTINATION_DB_DSN

./bin/reflow job create customer-backfill \
    --source-connection source-db --destination-connection dest-db \
    --source-table customers --destination-table customers_dest \
    --key-column id --key-type integer \
    --merge-keys id --write-semantics merge_upsert --batch-size 50 \
    --columns id,name,email,updated_at

./bin/reflow job validate customer-backfill
./bin/reflow job run      customer-backfill --yes
./bin/reflow job status   customer-backfill
./bin/reflow job batches  customer-backfill
```

`docker compose up` runs the full stack (API + worker + PostgreSQL + Temporal
+ sample data). A scripted version of the whole flow, including the
kill/restart recovery check, is one command: `make e2e-postgres`.

## How it works

```mermaid
flowchart LR
    CLI["reflow CLI"] --> API["API (control plane)"]
    API --> PG[("PostgreSQL<br/>runs · batches · checkpoints<br/>audit + events")]
    API --> TW[("Temporal<br/>durable workflows")]
    TW --> WK["Worker<br/>activities"]
    WK --> SRC[("Source<br/>PostgreSQL · keyset reads")]
    WK --> DST[("Destination<br/>PostgreSQL · transactional writes")]
    WK --> BL[("_reflow_batch_log<br/>atomic commit marker")]
    DST --- BL
```

For each run, Reflow processes bounded, ordered batches:

1. **Read** up to `batch_size` records strictly after the checkpoint via
   keyset pagination (never `OFFSET`).
2. **Write** the batch to the destination in one transaction: temp staging →
   `COPY` → upsert/append/replace → `_reflow_batch_log` marker. The target
   change and the marker commit atomically, or not at all.
3. **Verify** the outcome. If the commit reply is lost, the batch is marked
   `ErrUncertain` and reconciled by batch ID — never blindly retried.
4. **Advance the checkpoint** (monotonic + versioned compare-and-swap) only
   after a confirmed destination outcome.
5. **Reconcile at the end.** `completed` requires the destination to confirm
   every batch this run believes it committed, with matching counts.

Retries reuse the same deterministic `batch_id =
sha256(run_id | partition_id | range)`, so a replayed batch is detected
(`Duplicate: true`) instead of duplicating logical records.

### Write semantics

| Mode | Behavior | Requires |
|---|---|---|
| `merge_upsert` | `INSERT … ON CONFLICT (merge_keys) DO UPDATE` | unique constraint / PK on merge keys |
| `append` | plain insert; replay safety from the batch log | — |
| `replace_partition` | delete staged partition values, then insert, atomically | `--partition-column` among written columns |

## Verified behavior

Everything below was executed against live PostgreSQL 16 + a real Temporal
server in this environment — including the full race-detector test suite:

![go test ./... -count=1 -race — all packages passing](docs/assets/screenshot-tests.png)

And the recovery guarantee — a 50-batch run whose worker is killed mid-run,
then restarted, resumes from its checkpoint and finishes with no duplicate
rows:

![Worker killed mid-run, restarted, run completes at exactly 250 rows](docs/assets/screenshot-recovery.png)

Reproducible checks:

```bash
make test-race        # full suite under the race detector
make test-postgres    # + live PostgreSQL integration tests (TEST_POSTGRES_DSN)
make e2e-postgres     # scripted end-to-end incl. worker kill/restart
```

Release-gate fault injection (`TestCriticalUncertaintyNoDuplicateLogicalData`)
simulates a destination write that succeeds while the worker loses the
response, then proves the retry creates no duplicate logical data and the
final status stays truthful.

## Guarantees — and non-guarantees

**Made** (for the tested PostgreSQL connector modes):

- Bounded, ordered, resumable batching; durable per-partition checkpoints;
  monotonic + versioned advancement.
- Deterministic batch IDs; replay-safe retries; no duplicate logical records
  for `merge_upsert` / `append` / `replace_partition` on PostgreSQL.
- Checkpoint advances only after confirmed destination outcome.
- `completed` only with destination proof; otherwise
  `needs-reconciliation` with `error_code=reconciliation_unverified`.
- Pause / resume / cancel; immutable run config snapshots; audit + event
  history; scrubbed secrets in logs, errors, and the API; no plaintext
  credentials anywhere in job/connection config.

**Not made:**

- **No generic exactly-once.** At-least-once delivery is the baseline; safety
  comes from connector-level idempotency + reconciliation.
- No protection against source rows changing mid-run — pick a
  `consistency_model`: `immutable_range`, `snapshot`, or `high_water_mark`.
- No arbitrary schema evolution and no raw SQL proxy: identifiers are
  validated and quoted, values are parameterized.
- `replace_partition` is implemented for PostgreSQL only (the memory test
  connector rejects it explicitly).

## Connectors

| Connector | Role | Status |
|---|---|---|
| PostgreSQL | source | keyset reader; integer + text keys; schema/permission checks; live-tested |
| PostgreSQL | destination | transactional staging + `COPY` + upsert/append/replace-partition; atomic batch log; replay detection + `Reconcile`; live-tested incl. kill/restart |
| memory | test/demo | in-memory source + destination + fault injection |
| DynamoDB, Dagster | — | planned, behind interfaces; not implemented |

Connector authors: see [writing a connector](docs/connectors/writing-a-connector.md)
and the reusable contract suites in `internal/connectors/contracttest`.

## Documentation

| Document | Contents |
|---|---|
| [Documentation index](docs/README.md) | Map of everything below |
| [Architecture](docs/architecture/overview.md) | System shape, [batch protocol](docs/architecture/batch-protocol.md), [data model](docs/architecture/data-model.md), [checkpoint protocol](docs/architecture/checkpoint-protocol.md), [error model](docs/architecture/error-model.md) |
| [Connectors](docs/connectors/connector-contracts.md) | Contracts + [PostgreSQL destination](docs/connectors/postgres-destination.md) |
| [Configuration](docs/operations/configuration.md) | Environment variables and `secret_ref` |
| [Runbooks](docs/operations/runbooks.md) · [Troubleshooting](docs/operations/troubleshooting.md) | Operating and diagnosing runs |
| [Local development](docs/development/local-development.md) · [Testing](docs/development/testing.md) · [Coding standards](docs/development/coding-standards.md) | For contributors |
| [Threat model](docs/security/threat-model.md) · [Release checklist](docs/release-checklist.md) | Security and shipping |
| [Build log](docs/build-log.md) · [History](docs/history.md) · [Changelog](CHANGELOG.md) | What was built, what was verified, how the history is organized |
| [ADRs](docs/adr) | Architecture Decision Records |
| [API](api/openapi.yaml) | OpenAPI specification |

## Deployment

- **Local:** Docker Compose + `make dev` (see Quickstart).
- **Kubernetes:** Helm chart in `charts/reflow` (scaffold — renders and lints,
  not yet cluster-applied); separate API/worker Deployments, probes, PDBs,
  external secrets, Temporal + databases external by default.
- **Releases:** immutable image digests via CI; Argo CD reconciles, Kargo
  promotes dev → staging → production. Promoting a *software release* is
  never the same operation as promoting a *data backfill*.

## Project status

The correctness core is verified end-to-end locally. Still open: cluster
verification of Helm/Argo CD/Kargo, GitHub-runner CI execution record, image
signing/SBOM, OpenTelemetry exporters, DynamoDB/Dagster connectors, web UI,
multi-tenant RBAC/SSO. Details and honest evidence boundaries are in the
[build log](docs/build-log.md) and [release checklist](docs/release-checklist.md).

## Contributing · Security · License

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md)
(report vulnerabilities there — never paste credentials into issues).
Licensed under the [MIT License](LICENSE).

---

Built from the *Reflow Project Architecture and Integration Plan* v1.0; the
structured plan followed is [BUILD_PLAN.md](BUILD_PLAN.md).
