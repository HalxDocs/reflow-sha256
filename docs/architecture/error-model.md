# Error model

Retries are only safe when the error says what happened. Every connector error
is classified into exactly one of four sentinels (see
`internal/connectors`):

| Sentinel | Meaning | Engine behavior |
|---|---|---|
| `ErrRetryable` | Transient failure; the write definitely did not commit, or committing again is safe | Retry with backoff + jitter, up to `max_attempts` |
| `ErrPermanent` | Data, constraint, syntax, or permission problem | Fail the batch fast; surface scrubbed error |
| `ErrUncertain` | The destination may have committed; the caller cannot tell | Reconcile by batch ID before deciding |
| `ErrUnsupported` | Operation not implemented for this connector/mode | Fail fast; configuration error, not a retry |

## Rules

1. **Never guess.** If commit status is unknown, return `ErrUncertain`. A
   blind retry is what creates duplicates; a blind success is what loses data.
2. **Classify at the boundary.** Vendor errors (SQLSTATEs, SDK errors) are
   mapped once, inside the connector, using `%w` wrapping.
3. **Fail closed.** Unknown final reconciliation ⇒ `needs-reconciliation`,
   never `completed`.
4. **Scrub before surfacing.** Errors reaching logs, events, audit, or the API
   pass through `observability.Scrub`.

## PostgreSQL mapping

`wrapPgError` maps SQLSTATE classes:

| SQLSTATE prefix | Class | Sentinel |
|---|---|---|
| `08` (connection exception) | transient | `ErrRetryable` |
| `40` (transaction rollback incl. serialization / deadlock) | transient | `ErrRetryable` |
| `53` (insufficient resources) | transient | `ErrRetryable` |
| `57` (operator intervention) | transient | `ErrRetryable` |
| `22` (data exception) | permanent | `ErrPermanent` |
| `23` (integrity constraint violation) | permanent | `ErrPermanent` |
| `42` (syntax / access rule) | permanent | `ErrPermanent` |
| anything else | unclassified | wrapped as-is (engine treats conservatively) |

A commit whose reply is lost is always `ErrUncertain`, regardless of cause:
the transaction may have committed.

## Temporal mapping

Activities translate connector errors into Temporal retry behavior:

- `ErrRetryable` → application error (retryable by the activity retry policy).
- `ErrPermanent`, `ErrUnsupported` → non-retryable application error.
- `ErrUncertain` → reconcile first; if the destination confirms the batch,
  report success-with-duplicate; otherwise retry the write.

Retry policy: bounded exponential backoff with jitter and `max_attempts` from
job config. Exhaustion leaves the batch/run in a diagnosable failure state —
never silently `completed`.
