# Writing a connector

A connector is a leaf package that implements `connectors.Source`,
`connectors.Destination`, or both. Business logic imports only the interfaces
in `internal/connectors`; vendor SDKs stay inside the connector package.

## Source

```go
type Source interface {
    Plan(ctx context.Context, spec ReadSpec) (Plan, error)
    ReadBatch(ctx context.Context, cursor Cursor, limit int) (Batch, error)
    Close(ctx context.Context) error
}
```

Requirements:

1. **Stable ordering.** Return records in ascending order of one unique,
   indexed key. No `OFFSET` pagination.
2. **Bounded pages.** Never return more than `limit` records.
3. **Repeatable cursor.** The same cursor + limit must return the same page
   while the underlying range is unchanged.
4. **Correct exhaustion.** After the last page, the final `NextCursor` must
   return an empty batch.
5. **No user SQL.** Validate identifiers; quote them; parameterize values.
6. **Plan without side effects.** `Plan` validates schema/permissions and may
   estimate counts, but must not write.

## Destination

```go
type Destination interface {
    Validate(ctx context.Context, spec WriteSpec) error
    Prepare(ctx context.Context, spec WriteSpec) error
    WriteBatch(ctx context.Context, batch Batch, idempotencyKey string) (WriteResult, error)
    Reconcile(ctx context.Context, batchID string) (ReconcileResult, error)
    Close(ctx context.Context) error
}
```

Requirements:

1. **Idempotency.** The same `idempotencyKey` must not apply the batch twice.
   Return `Duplicate: true` when you detect a replay.
2. **Atomicity.** The target change and whatever marker proves commit must be
   committed together, or `Reconcile` must be able to determine the truth.
3. **Honest uncertainty.** If you cannot tell whether commit succeeded, return
   an error wrapping `connectors.ErrUncertain`; never return success blindly.
4. **Reconciliation.** `Reconcile` reports committed + destination count for a
   batch ID, or not committed.
5. **Error classes.** Wrap transient failures with `ErrRetryable`, permanent
   data/config errors with `ErrPermanent`, unsupported operations with
   `ErrUnsupported`.
6. **Bounded resources.** Pin sessions when protocol state requires it; close
   cursors and connections; honor context cancellation.

## Contract tests

Use the shared suites:

```go
contracttest.ContractTestSource(t, func(t *testing.T) contracttest.SourceFixture { ... })
contracttest.ContractTestDestination(t, func(t *testing.T) contracttest.DestinationFixture { ... })
```

The destination suite checks unknown-batch reconciliation, write visibility,
replay without duplication, and the empty-batch no-op. The source suite checks
page bounds, full ordered reads, repeatable cursors, and exhaustion. Add
connector-specific tests for SQL generation, permissions, type mapping, and
failure classification.

## Registering a connector

1. Add a `ConnectionKind...` constant and validation in `internal/jobs`.
2. Add the kind to the API's request validation and CLI flags.
3. Construct the connector in `internal/temporal`'s factory.
4. Add a live integration test gated on an environment variable.
5. Document the connector's semantics and limitations in `docs/connectors`.
6. Do not claim a connector is verified until the live test has run against a
   real instance.
