# Release checklist

A release is a software artifact. A data operation is not a release. Do not
promote a backfill with a container image.

## Every change

- [ ] `gofmt -l .` is clean.
- [ ] `go vet ./...` is clean.
- [ ] `go test ./... -count=1 -race` passes.
- [ ] `TEST_POSTGRES_DSN=... go test ./... -count=1` passes (live source +
      destination integration tests).
- [ ] New behavior has a test; bug fixes have a regression test.
- [ ] No secrets, DSNs, or tokens in the diff.
- [ ] Docs updated where behavior, configuration, or guarantees changed.
- [ ] "Verified" claims name the command or test that produced them.

## Before tagging

- [ ] `go build ./...` and `make build` produce `reflow`, `reflow-api`,
      `reflow-worker`.
- [ ] `docker build -f deployments/docker/Dockerfile .` succeeds.
- [ ] `helm lint charts/reflow` and `helm template` succeed.
- [ ] Image runs as non-root and has CA certificates.
- [ ] Compose file starts PostgreSQL + Temporal + API + worker locally.
- [ ] A local end-to-end run reaches a truthful terminal status with the
      PostgreSQL destination.
- [ ] Recovery scenario: kill the worker mid-run, restart, verify checkpoint
      resume and no duplicate rows.
- [ ] OpenAPI renders and matches the handlers.
- [ ] ADRs and runbooks reflect the shipped behavior.

## Production gate (not satisfied by this repo alone)

- [ ] Managed PostgreSQL with TLS and backups; migration rollback plan.
- [ ] Temporal production cluster (not `start-dev`).
- [ ] External secret manager wired; no secrets in ConfigMaps or images.
- [ ] Least-privilege database roles for source and destination.
- [ ] Destination table has the unique constraint required by `merge_upsert`.
- [ ] `_reflow_batch_log` pre-created or `CREATE` granted.
- [ ] Alerts for stalled runs, repeated failures, checkpoint not advancing,
      and `needs-reconciliation` runs.
- [ ] Load test at the expected batch size and record rate.
- [ ] On-call runbook reviewed with the team that will operate it.
- [ ] Security review and dependency/image scan.
- [ ] Disaster recovery: restore control DB, resume Temporal, reconcile
      in-flight runs.

## Promotion

1. Build once; promote the immutable digest.
2. Argo CD reconciles the environment.
3. Kargo promotes dev → staging → production with smoke + recovery checks and
   a human gate.
4. Record the digest, the migration set, and the verification evidence.
