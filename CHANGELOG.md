# Changelog

All notable changes to Reflow are recorded here. The project is pre-1.0, so
minor versions may include breaking changes.

## [Unreleased]

### Added
- GitHub-ready README with badges, architecture diagram, and real terminal
  screenshots of the backfill, race-test, and worker-recovery runs
  (`docs/assets/`).
- Scripted end-to-end check (`scripts/e2e-postgres.sh`, `make e2e-postgres`):
  live PostgreSQL→PostgreSQL smoke test including a worker kill/restart
  recovery run; also wired as a CI job gating tagged releases.
- Documentation index, local-development guide, PostgreSQL destination and
  error-model docs; expanded unit coverage for config, auth, runs, checkpoint,
  API client, and connector helpers.
- Transactional PostgreSQL destination: temporary staging table, binary `COPY`,
  `INSERT ... ON CONFLICT` upsert, `append`, and `replace_partition`, with the
  target write and `_reflow_batch_log` marker in one transaction.
- Replay detection and `Reconcile` for the PostgreSQL destination.
- Reusable source and destination contract-test suites
  (`internal/connectors/contracttest`).
- `--partition-column` CLI flag and `replace_partition` validation.
- Data model, checkpoint protocol, configuration, troubleshooting, threat
  model, connector-authoring, coding-standards, and release-checklist docs.
- Tests for config, auth, runs lifecycle, and checkpoint memory store.

### Changed
- The first supported path is PostgreSQL source → PostgreSQL destination
  (ADR-005 revised). Snowflake was removed rather than shipped unverified.
- README, build log, OpenAPI, Helm values, Compose, and examples updated for
  the PostgreSQL destination.

### Fixed
- Final reconciliation is fail-closed: `completed` requires destination proof;
  otherwise the run is `needs-reconciliation`.
- PostgreSQL destination pins one session per batch so temp tables, `COPY`,
  transactions, and the batch marker share a session.
- The memory connector rejects `replace_partition` instead of silently
  appending.

### Removed
- The Snowflake connector, SQL builders, example, and `gosnowflake` dependency.

## [0.1.0] - 2026-12-11

- Initial modular monolith: connector contracts, batch engine, jobs/runs
  domain, PostgreSQL storage + migrations, Temporal workflow/activities, API,
  CLI, secrets, observability, Docker/Compose, Helm, Argo CD/Kargo scaffolds,
  CI, and docs.
