# ADR-006: Kubernetes is production target; Docker Compose is local quickstart

Status: Accepted
Date: 2026-12-11

## Context
Need local zero-cloud quickstart + production deployment target; avoid
microservices prematurely.

## Decision
**Local:** Docker Compose (API, worker, PostgreSQL, Temporal local dev;
optional DynamoDB Local; secrets via env / git-ignored local file; sample
data; no cloud account for basic demo). **Production:** Kubernetes. **Helm**
chart `charts/reflow`. Separate API + worker Deployments + images + service
accounts; ConfigMaps + external secrets (never Git); probes; resource
requests/limits; PDBs; network policies; least privilege; autoscaling on
queue/throughput/downstream with bounded per-job/connector/destination
concurrency; graceful shutdown/draining; rolling upgrades + workflow + worker
versioning; Temporal + production DBs external by default. Modular monolith;
split services only on demonstrated need.
