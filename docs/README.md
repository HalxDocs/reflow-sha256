# Documentation index

Start here. For the canonical status of what is verified versus planned, read
[build-log.md](build-log.md) — it is the source of truth, not this index.

## Architecture

- [Overview](architecture/overview.md) — system shape and package layout.
- [Batch protocol](architecture/batch-protocol.md) — bounded batches,
  deterministic IDs, write semantics, reconciliation.
- [Data model](architecture/data-model.md) — control-plane tables and invariants.
- [Checkpoint protocol](architecture/checkpoint-protocol.md) — monotonic,
  versioned advancement after confirmed writes.
- [Error model](architecture/error-model.md) — retryable / permanent /
  uncertain / unsupported classification.

## Connectors

- [Connector contracts](connectors/connector-contracts.md) — the `Source` /
  `Destination` guarantees Reflow depends on.
- [PostgreSQL destination](connectors/postgres-destination.md) — transactional
  staging, upsert/append/replace-partition, batch log.
- [Writing a connector](connectors/writing-a-connector.md) — how to add one.

## Operations

- [Configuration](operations/configuration.md) — environment variables and
  `secret_ref`.
- [Runbooks](operations/runbooks.md) — pause, resume, cancel, investigate a run.
- [Troubleshooting](operations/troubleshooting.md) — symptom-driven diagnosis.

## Development

- [Local development](development/local-development.md) — run everything locally.
- [Testing](development/testing.md) — test layers and the release gate.
- [Coding standards](development/coding-standards.md).

## Security and releases

- [Threat model](security/threat-model.md)
- [Release checklist](release-checklist.md)

## Project records

- [Build log](build-log.md) — what was built and what was actually verified.
- [Commit history](history.md) — how the history is organized and reviewed.
- [ADRs](adr/) — architecture decision records.
- [Changelog](../CHANGELOG.md)
- [Build plan](../BUILD_PLAN.md) — the structured plan the work followed.
