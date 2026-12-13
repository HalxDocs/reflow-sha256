# Threat model (v1)

This is a working threat model, not a certification. It records the assets,
trust boundaries, and mitigations that exist today, and the gaps that remain.

## Assets

1. Source and destination data (possibly regulated).
2. Connection credentials and API tokens.
3. Reflow's control database: job definitions, run state, checkpoints, audit.
4. Integrity of the "committed" claim: a false `completed` is a security-relevant
   correctness failure.

## Trust boundaries

| Boundary | Untrusted side | Trusted side |
|---|---|---|
| Client → API | CLI, operator, automation | API process |
| API → database | API | PostgreSQL |
| Worker → source/destination | network | data stores |
| Worker → secret resolver | worker | env/file/Vault |
| Repository → CI/CD | contributors | release pipeline |

## Primary threats and mitigations

### SQL injection through identifiers

Table, column, schema, key, merge-key, and partition names are validated
against `^[a-zA-Z_][a-zA-Z0-9_]*$` and quoted. Values are parameterized or sent
through binary `COPY`; no raw SQL fragments are accepted from users.

### Credential leakage

Credentials live behind `secret_ref` (`env://`, `file://`, external managers).
`Connection.Validate` rejects plaintext-looking secret keys in `config_json`.
DSNs and tokens are excluded from JSON/log summaries. Error messages are
scrubbed before they reach logs, events, or audit rows. The API token is
compared in constant time and never printed.

### Unauthorized access

v1 supports a bearer token for the API and project-scoped requests. Empty token
is development-only; production startup fails without one. RBAC/SSO and
fine-grained roles are **not implemented**.

### Replay / duplicate writes

At-least-once delivery is the baseline. Destinations must make retries safe:
PostgreSQL commits the target change and `_reflow_batch_log` marker in one
transaction, detects the same `batch_id`, and reports `Duplicate`. A false
"committed" claim is prevented by fail-closed reconciliation.

### Malicious or accidental destructive operations

`replace_partition` deletes only the partition values present in the staged
batch, inside the same transaction. There is no CLI verb for arbitrary SQL or
table drops. The API validates identifiers and body size, and disallows unknown
JSON fields.

### Secret exfiltration from a compromised worker

A compromised worker can read any secret its jobs reference and any data those
jobs can read. Mitigations available today: least-privilege database roles,
per-job connections, external secret managers, and network policy (scaffolded).
There is no sandbox or process isolation beyond the container.

### Supply chain

Dependencies are pinned in `go.mod`/`go.sum`; CI includes build + test + image
scan. The image runs as non-root. **Not yet done:** signed images, SBOM
attestation, dependency provenance, and reproducible builds.

## Out of scope for v1

- Multi-tenant isolation with adversarial tenants.
- End-to-end encryption of data in transit beyond database TLS.
- Field-level encryption or tokenization.
- Customer-managed keys / key rotation.
- Audit log immutability against a compromised database administrator.
- Penetration testing or third-party audit.

## Reporting

See [SECURITY.md](../../SECURITY.md). Do not include real credentials or
customer data in a report.
