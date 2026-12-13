# ADR-004: Batch delivery is at-least-once; connector-specific idempotency + reconciliation provide safe retries

Status: Accepted
Date: 2026-12-11

## Context
Cross-system writes can't promise exactly-once. A destination commit can
succeed while the worker loses the response; retry must not duplicate or lose
data; unknown outcomes must not silently advance.

## Decision
Baseline = **at-least-once**. Batch protocol: deterministic batch ID from
immutable run + partition + key range; bounded repeatable reads; keyset
pagination; deterministic transforms; staging; idempotent destination write;
verification; checkpoint advance only after confirmed outcome; reconcile
uncertain before retrying; `needs-reconciliation`. Safe retry promised **only**
for tested connector modes (`append` + batch marker; `merge_upsert` on stable
business keys; PostgreSQL transactional staging + `INSERT ... ON CONFLICT` + batch log;
etc.). No blanket exactly-once claims. **Release gate:** committed-but-
response-lost test; no duplicate logical data; truthful final status.

## Consequences
Connectors must document write guarantees + limitations; contract tests; error
taxonomy retryable/permanent/uncertain; monotonic checkpoints.
