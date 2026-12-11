# Security policy

## Reporting a vulnerability

Please report security vulnerabilities **privately** (e.g. GitHub Security
Advisory on this repository), not in public issues. We aim to acknowledge
within 72 hours and provide a fix or mitigation plan. Please don't include
real secrets in reports; minimal reproductions with scrubbed data.

## Security baseline (implemented + required)

- No plaintext credentials in job configuration, run snapshots, logs, CLI
  history, audit events, Git, or API responses. Secrets are `secret_ref`
  references resolved at runtime by an external secret manager
  (`env://`, `file://`, `vault://`, cloud secret manager schemes; v1
  implements `env` + `file`, `file` roots restrictable). Reject
  `password`/`token`/`secret`/`api_key`/`dsn`/`connection_string` keys;
  reject embedded URI passwords; `ValidateSecretRef`.
- Least-privilege database roles + cloud permissions; short-lived credentials
  where possible; workload identity (e.g. IRSA) where applicable.
- TLS in transit; encryption at rest; production `DATABASE_URL` must not
  disable TLS; `REFLOW_API_TOKEN` required in production.
- Project-level authorization on jobs, connections, runs, logs; server-side
  checks; `X-Project-ID` scoping; constant-time token compare. RBAC/SSO
  planned. 
- Redact SQL parameters, tokens, personal data, connector error payloads;
  scrub event payloads; truncate; never print connection strings. 
- Audit actor + action + resource + scrubbed metadata; append-only.
- Validate + constrain user-supplied input; strict identifier validation +
  quoting; no raw SQL injection; not an unrestricted SQL proxy; query
  constraints; body limits; rate limiting; `context` timeouts; panic recovery.
- Dependency scanning (`govulncheck`, CI scan); image scanning; immutable
  image digests; no secrets in images.
