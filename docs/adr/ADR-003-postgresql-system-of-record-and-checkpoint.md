# ADR-003: PostgreSQL is the initial system of record and checkpoint backend

Status: Accepted
Date: 2026-12-11

## Context
Reflow needs durable jobs, connections metadata, runs, batches, checkpoints,
audit, events; progress must survive crashes; checkpoint advancement must be
monotonic + versioned; no premature DynamoDB complexity.

## Decision
PostgreSQL is Reflow's system-of-record + initial checkpoint store. Schema:
projects, connections (non-secret + secret_ref), jobs (+version + config),
runs (+immutable config_snapshot + connection snapshot + temporal links),
partitions (+leases for later), batches, checkpoints (+version + monotonic +
status), audit_events (append-only), run_events. Conditional updates +
SELECT FOR UPDATE; optimistic version; transactions where destination &
checkpoint share transactional system; cross-system writes rely on idempotency
+ reconciliation. Indexes per plan; retention policies. Credentials in secret
manager; DB holds references + non-sensitive metadata. **Temporal persistence
is separate.**
