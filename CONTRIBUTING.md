# Contributing

Thanks for your interest in Reflow.

## Development

```bash
go version            # Go 1.26+
docker compose up -d postgres temporal
make test
make test-race
make vet
make build
```

Code style: `gofmt`, `go vet`, `golangci-lint`. Comments explain *why*;
exported identifiers get doc comments. Keep changes consistent with
surrounding structure. Small, atomic commits with clear conventional-commit
messages. **No secrets in commits.** `.env` git-ignored.

## Ground rules

- Correctness under partial failure is the primary engineering work. Read
  [docs/architecture/batch-protocol.md](docs/architecture/batch-protocol.md).
- **At-least-once baseline; safe retries only for tested connector modes.**
  Don't claim exactly-once. Uncertain outcomes → reconciliation, not blind
  retry.
- Connectors implement + prove the contract; see
  [docs/connectors](docs/connectors). Connector changes need contract tests +
  fault injection + honest limitation docs.
- Security baseline: secrets by `secret_ref`; no plaintext; scrub logs;
  validate + quote identifiers; no unrestricted SQL proxy; project
  authorization; least privilege. Security issues → [SECURITY.md](SECURITY.md),
  not public issues.
- Architecture changes need an ADR in `docs/adr`. 

## Architecture Decision Records

ADR-001 Temporal · ADR-002 Dagster optional · ADR-003 PostgreSQL · ADR-004
at-least-once + idempotency + reconciliation · ADR-005 PostgreSQL→PostgreSQL ·
ADR-006 Kubernetes + Compose · ADR-007 Argo CD + Kargo.

## Good first issues

Docs · connector contract tests · additional PostgreSQL key types · CLI
polish · OpenAPI accuracy · runbooks · failure-injection examples · Helm
verification. Transparent roadmap; newcomer-friendly tasks; migration guides.
