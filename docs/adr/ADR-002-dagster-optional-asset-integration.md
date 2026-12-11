# ADR-002: Dagster is an optional data-asset integration, not the batch execution authority

Status: Accepted
Date: 2026-12-11

## Context
Teams using Dagster want backfills to participate in asset lineage,
materialization, asset scheduling. Orchestration overlap must not create two
authoritative run engines.

## Decision
Dagster (later milestone) is optional. **Dagster owns** data-asset definitions,
dependencies, asset-level scheduling; **materialization reporting**. **Reflow
owns** individual long-running run execution, retries, pause/resume, checkpoints,
batch semantics, connector correctness, run status; **Reflow PostgreSQL owns**
business-level run + audit. One source of truth for execution status. Integration
= Dagster launches Reflow run via API; receives lifecycle + materialization
events; passes partition ranges / asset metadata; Reflow validates + snapshots
immutable run config. MVP adapter = small HTTP integration or Dagster
resource/op, not embedding Dagster in Go. **Not** replacing Dagster; **not**
Dagster + Temporal both authoritative for same run.
