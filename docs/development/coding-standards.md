# Coding standards

These are the conventions the codebase already follows. They are intentionally
small and enforceable by reading a diff.

## Packages

- One reason to change per package. Connectors are leaves; they do not import
  the engine, API, or Temporal.
- Interfaces live where they are consumed, not where they are implemented, when
  that keeps dependencies pointing inward.
- No global mutable state. Constructors take dependencies explicitly.
- `context.Context` is the first parameter of anything that does I/O; never
  store it in a struct.

## Errors

- Wrap with `%w` and add context: `fmt.Errorf("postgres destination: copy: %w", err)`.
- Classify once, at the boundary: `ErrRetryable`, `ErrPermanent`,
  `ErrUncertain`, `ErrUnsupported`.
- Never return a bare `errors.New` for a condition a caller may branch on; use
  a sentinel.
- Scrub secrets before an error reaches a log, event, or audit row.

## SQL

- Validate identifiers with `jobs.ValidateIdentifier`; quote with
  `QuoteIdent`. Never interpolate values.
- Use parameter placeholders or binary `COPY` for data.
- Keyset pagination, not `OFFSET`.
- Every multi-statement write that must be all-or-nothing runs in one
  transaction on one pinned connection.
- Classify SQLSTATEs (`08`, `40`, `53`, `57` retryable; `22`, `23`, `42`
  permanent) rather than string-matching messages.

## Concurrency

- Prefer channels for ownership transfer and mutexes for short critical
  sections.
- A checkpoint advance is a CAS; do not "last write wins".
- Bound goroutines and in-flight work. Backpressure is a feature.
- Tests that assert concurrency behavior must run under `-race`.

## Tests

- Table-driven where the cases share a shape.
- Integration tests are gated on an environment variable and skip cleanly.
- Each test creates its own scratch tables/IDs and drops them.
- Assert behavior, not implementation details, except for SQL builders where
  the generated string is the contract.
- Add a regression test with every bug fix.

## Documentation

- Package comments explain *why* the package exists and its invariants.
- Exported identifiers have doc comments.
- Operational claims in docs must name the command or test that proves them.
- Keep "verified" and "planned" in separate sections; never blur them.

## Commits

- One logical change per commit; imperative subject; body explains the *why*
  and any trade-off.
- Tests and the code they cover may share a commit when splitting would leave
  the tree untestable.
- Do not commit secrets, generated binaries, or local `.env` files.
