# Local development

Everything needed runs locally: Go, Docker (PostgreSQL 16 + Temporal dev
server), `psql`, and `python3` (only for the e2e script's JSON assertions).
No cloud account is required.

## Quickstart

```bash
make dev            # docker compose: postgres + temporal, then api + worker
```

or the explicit version:

```bash
docker compose up -d postgres temporal
make build-only
export DATABASE_URL='postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable'
export SOURCE_DB_DSN="$DATABASE_URL" DESTINATION_DB_DSN="$DATABASE_URL"
./bin/reflow-api &        # :8080
./bin/reflow-worker &     # task queue "reflow"
```

The API applies embedded migrations on startup (`REFLOW_AUTO_MIGRATE=true`)
and bootstraps the default project. `docker-compose.yml` wires the same
services with the sample dataset (`examples/postgres-to-postgres/sample.sql`)
loaded into PostgreSQL automatically.

## First run

```bash
cp .env.example .env     # adjust ports if your local PG is not 5432
./bin/reflow init

./bin/reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN
./bin/reflow connection add postgres --name dest-db   --secret-ref env://DESTINATION_DB_DSN

./bin/reflow job create customer-backfill \
  --source-connection source-db --destination-connection dest-db \
  --source-table customers --destination-table customers_dest \
  --key-column id --key-type integer --merge-keys id \
  --write-semantics merge_upsert --batch-size 50 \
  --columns id,name,email,updated_at

./bin/reflow job validate customer-backfill
./bin/reflow job run customer-backfill --yes
./bin/reflow job status customer-backfill
```

See [examples/postgres-to-postgres](../examples/postgres-to-postgres/README.md)
for details.

## Tests

```bash
make test                                        # unit + contract (no services)
make test-race                                   # with the race detector
TEST_POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable' \
  make test-postgres                             # live PostgreSQL tests
make e2e-postgres                                # scripted end-to-end + recovery
```

Environment-gated tests skip cleanly when `TEST_POSTGRES_DSN` is unset; CI sets
it against a service container.

## Layout

| Path | What |
|---|---|
| `cmd/reflow` | CLI |
| `cmd/reflow-api` | HTTP control plane |
| `cmd/reflow-worker` | Temporal worker |
| `internal/temporal` | workflow, activities, connector factories |
| `internal/connectors` | contracts + `postgres`, `memory`, `contracttest` |
| `internal/storage/postgres` | repositories, checkpoint store, migrations |
| `internal/api` | HTTP handlers + CLI client |
| `internal/jobs`, `internal/runs`, `internal/checkpoint` | domain + invariants |
| `scripts/e2e-postgres.sh` | live smoke + kill/restart recovery check |

## Ports

| Service | Default |
|---|---|
| API | `:8080` (`REFLOW_API_ADDR`) |
| PostgreSQL | `5432` in compose; the long-lived dev containers used during development listened on `5433` |
| Temporal | `7233` (frontend), `8233` (UI) |
