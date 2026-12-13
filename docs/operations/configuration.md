# Configuration

Reflow reads process configuration from the environment. Secrets are never
inline in job or connection config; they are references resolved by the worker.

## Core

| Variable | Default | Purpose |
|---|---|---|
| `REFLOW_ENV` | `development` | `development` or `production`; production adds validation |
| `REFLOW_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `REFLOW_LOG_FORMAT` | `json` | structured logs (JSON is the production default) |
| `DATABASE_URL` / `REFLOW_DATABASE_URL` | — | Reflow's PostgreSQL system of record |
| `REFLOW_TEMPORAL_HOST_PORT` | `localhost:7233` | Temporal frontend |
| `REFLOW_TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `REFLOW_TEMPORAL_TASK_QUEUE` | `reflow` | worker task queue |
| `REFLOW_API_ADDR` | `:8080` | HTTP listen address |
| `REFLOW_API_TOKEN` | — | bearer token; **required in production** |
| `REFLOW_PROJECT_ID` | `default` | bootstrap project ID |
| `REFLOW_PROJECT_NAME` | `Default` | bootstrap project name |
| `REFLOW_ACTOR` | `local-dev` | actor recorded on bootstrap/audit |
| `REFLOW_AUTO_MIGRATE` | `true` | apply embedded migrations at startup |
| `REFLOW_SECRET_FILE_ROOTS` | — | comma-separated roots allowed for `file://` secrets |

Production validation also requires `sslmode=require` or stronger in
`DATABASE_URL`; `sslmode=disable` is rejected.

## Connection secrets

A connection stores `secret_ref`, never the secret itself:

- `env://SOURCE_DB_DSN` — the worker reads the environment variable.
- `file:///run/secrets/source-db` — a file under an allowed root.
- `vault://...`, `awssm://...`, etc. — future/external resolvers.

PostgreSQL connections accept two modes:

- `mode=dsn` (default when no `host`): `secret_ref` resolves to a full DSN.
- `mode=fields`: `host`, `port`, `user`, `database`, `sslmode` come from
  `config_json`; `secret_ref` resolves to the password.

Example:

```bash
export SOURCE_DB_DSN='postgres://reflow_ro:...@source:5432/app?sslmode=require'
export DESTINATION_DB_DSN='postgres://reflow_rw:...@dest:5432/app?sslmode=require'

reflow connection add postgres --name source-db --secret-ref env://SOURCE_DB_DSN --mode dsn
reflow connection add postgres --name dest-db   --secret-ref env://DESTINATION_DB_DSN --mode dsn
```

## CLI

| Variable | Default | Purpose |
|---|---|---|
| `REFLOW_API_URL` | `http://localhost:8080` | API endpoint used by the CLI |
| `REFLOW_API_TOKEN` | — | bearer token sent by the CLI |
| `REFLOW_OUTPUT` | `text` | `text` or `json` |
| `REFLOW_PROJECT_ID` | `default` | project scope for CLI requests |

## Worker and API

The API and worker need the same `DATABASE_URL` and Temporal settings. The
worker additionally needs the source/destination secrets referenced by jobs.
The API never needs data-plane credentials; it stores and validates config,
then schedules workflows.

In Kubernetes, put non-secret settings in a ConfigMap and secrets in an
external secret store, referenced by `secret_ref`. Do not put real values in
`values.yaml` or Git.
