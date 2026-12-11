# ADR-007: Argo CD reconciles desired cluster state; Kargo promotes releases between environments

Status: Accepted
Date: 2026-12-11

## Context
Releases need immutable, tested, environment-promoted delivery without
conflating application releases with customer data backfills.

## Decision
**Argo CD** reconciles Kubernetes to Git-declared desired state; Helm +
overlays per env; secrets external; health + sync policies; production manual
approval. **Kargo** promotes **immutable image digests** (not `latest`):
build → test → scan → publish → Freight → dev → staging (integration +
recovery + smoke + migration-compat + connector tests) → human/policy gate →
production; Kargo updates Git; Argo CD syncs. Release flow in CI. **Kargo
promotes software releases, not individual customer data backfills;** data
operations are Reflow/Temporal runs; keep data-operation definitions separate
from app release promotion. **Argo CD deploys Reflow; it does not orchestrate
customer data backfills.**
