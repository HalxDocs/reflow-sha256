# Testing strategy

Goal: prove behavior **under failure**, not only successful data movement.

## Levels

| Level | What to verify |
|---|---|
| Unit | Batch planning; cursor logic; keyset; key type; config validation; retry classification; checkpoint monotonicity; checkpoint version; batch ID determinism; transforms; SQL builders; redaction; secret refs; run lifecycle transitions; CLI rendering |
| Connector contract | Consistent reads; repeatable + bounded ranges; ordering; `NEXT`; empty; injection rejection; schema checks; permissions; idempotent writes; replay; concurrent replay; verification; reconciliation; error mapping; close; throttling; `merge_upsert` keys; `append` replay; `replace_partition` behavior; destination counts |
| Integration | PostgreSQL → PostgreSQL end-to-end, realistic schemas + batch sizes; PostgreSQL migrations + repos + checkpoint (live); PostgreSQL source keyset + text + integer + bounds + injection (live); concurrent migrations; concurrent checkpoint advance; memory e2e |
| Temporal | Workflow signals (pause/resume/cancel); retries; timeouts; heartbeats; determinism; version compatibility; kill + restart recovery; duplicate starts; permanent vs retryable; uncertain + reconciliation; `needs-reconciliation`; `testsuite`; real local server e2e |
| Fault injection | Kill workers; kill after read; kill after staging; kill after destination commit before response; kill after checkpoint advance before event; drop connections; delayed responses; throttle; restart pods; `FailAfterCommitOnce`; `FailBeforeCommitOnce`; concurrent workers; lease contention; checkpoint stale versions; source mutation; paused in-flight |
| Concurrency | Duplicate starts; lease contention; parallel partitions; stale checkpoint updates; concurrent `Advance`; `version conflict`; `checkpoint backwards`; replay; rate-limit |
| Deployment | Rolling restart; API upgrade; worker versioning; workflow version upgrade with active runs; secret rotation; migration compatibility; Argo CD + Kargo reconciliation (cluster-level; not run here) |
| Security | Credential redaction; no secrets in config/logs/events/audit; `secret_ref`; authorization boundaries; project scoping; SQL injection rejection; dependency scanning (`govulncheck`); least privilege; TLS |

## Commands

```bash
make test            # go test ./...
make test-race       # -race
make test-postgres   # TEST_POSTGRES_DSN=... go test ./... -tags=integration? no, auto-skip
make test-temporal   # Temporal testsuite; local server e2e separate
make vet
make lint            # golangci-lint if installed
make e2e-postgres    # scripted live smoke + worker kill/restart recovery
```

Live PostgreSQL: `TEST_POSTGRES_DSN=postgres://...` enables both the source
and destination integration tests. The scripted end-to-end check
(`scripts/e2e-postgres.sh`) additionally proves the real API + worker +
Temporal path, including killing and restarting the worker mid-run; it runs
in CI as the `e2e` job. Live Temporal local:
`temporal server start-dev`. Don't run
fault-injection against production. Leave records / logs / test data as found;
tests create + drop scratch + unique IDs.

## Release gate

**Do not call the MVP production-ready until** `TestCriticalUncertaintyNoDuplicateLogicalData`
**passes for the claimed connector mode** — simulate destination write success
+ lost response; prove retry creates no duplicate logical data; prove run
reaches truthful final status; checkpoint advancement + event ordering +
reconciliation. Additional release checks: live PostgreSQL→PostgreSQL; kill +
restart worker recovery; secret redaction; `go test -race`; `govulncheck`;
migration + backward-compatible workflow checks; ops diagnosis from CLI/API.

## Connector contract test suite

`docs/connectors/connector-contracts.md`. Run
`contracttest.ContractTestDestination(t, newFixture)`.
`memory` always runs; PostgreSQL runs when `TEST_POSTGRES_DSN` is set.

## What we verified in this environment

See [../build-log.md](../build-log.md).
