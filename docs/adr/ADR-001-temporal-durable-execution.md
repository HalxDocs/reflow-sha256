# ADR-001: Temporal is the durable execution engine for Reflow runs

Status: Accepted
Date: 2026-12-11

## Context
Long-running backfills must survive worker/API/process failure; retries,
timers, signals, recovery must not rely on pod restarts or in-memory state.

## Decision
Temporal owns per-run durable execution: `BackfillWorkflow`; retries; timeouts;
heartbeats; pause/resume/cancel signals; versioning; recovery; stable workflow
IDs; duplicate-start rejection. Workflows are deterministic; side effects are
activities. Temporal's internal workflow history is **not** duplicated in
Reflow tables; Reflow stores business-level run/batch/checkpoint truth + links
(`temporal_workflow_id`, `temporal_run_id`).

## Consequences
+ Recovery correctness rests on Temporal + idempotent batch protocol, not
  custom reimplementation.
+ Workflow changes need Temporal versioning/patching; worker versioning.
+ Two sources of truth must not drift: Reflow owns execution status surfaced to
  users; Temporal owns workflow history internally.
