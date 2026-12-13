// Package postgres implements PostgreSQL Source and Destination connectors.
//
// The destination writes each batch in a single transaction:
//
//	CREATE TEMP TABLE ... (LIKE target) ON COMMIT DROP
//	COPY staging FROM records
//	INSERT ... ON CONFLICT (merge_keys) DO UPDATE   -- or INSERT for append
//	INSERT INTO _reflow_batch_log (batch_id, ...) VALUES (..., 'committed')
//	COMMIT
//
// The target change and the batch-log marker are atomic, so a replay can be
// detected from the log even if the caller never saw the commit reply. A
// failed batch never leaves a marker, and a committed batch can never be
// applied twice through this connector. Identifiers are validated and quoted;
// values are sent through pgx's binary COPY protocol, never interpolated.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
)

// batchLogTable is the append-only per-destination batch marker.
const batchLogTable = "_reflow_batch_log"

// Destination applies batches idempotently to PostgreSQL.
type Destination struct {
	pool     *pgxpool.Pool
	ownsPool bool
	spec     connectors.WriteSpec
}

// OpenDestination opens a pool and returns a destination.
func OpenDestination(ctx context.Context, dsn string, spec connectors.WriteSpec) (*Destination, error) {
	if dsn == "" {
		return nil, fmt.Errorf("postgres destination: dsn is required (resolve secret_ref outside; never log it)")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres destination: open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres destination: ping: %w", err)
	}
	return &Destination{pool: pool, ownsPool: true, spec: spec}, nil
}

// NewDestinationFromPool wraps an existing pool. For tests.
func NewDestinationFromPool(pool *pgxpool.Pool, spec connectors.WriteSpec) *Destination {
	return &Destination{pool: pool, ownsPool: false, spec: spec}
}

// BatchLogTableName returns the schema-qualified batch-log table.
func BatchLogTableName(schema string) string {
	if schema == "" {
		schema = "public"
	}
	return QuoteIdent(schema) + "." + QuoteIdent(batchLogTable)
}

func (d *Destination) mergedSpec(spec connectors.WriteSpec) connectors.WriteSpec {
	out := d.spec
	if spec.Schema != "" {
		out.Schema = spec.Schema
	}
	if spec.Table != "" {
		out.Table = spec.Table
	}
	if len(spec.MergeKeys) > 0 {
		out.MergeKeys = spec.MergeKeys
	}
	if spec.WriteSemantics != "" {
		out.WriteSemantics = spec.WriteSemantics
	}
	if len(spec.Columns) > 0 {
		out.Columns = spec.Columns
	}
	if spec.PartitionColumn != "" {
		out.PartitionColumn = spec.PartitionColumn
	}
	if out.Schema == "" {
		out.Schema = "public"
	}
	if out.WriteSemantics == "" {
		out.WriteSemantics = jobs.WriteSemanticsMergeUpsert
	}
	return out
}

func validateWriteSpec(spec connectors.WriteSpec) error {
	if err := jobs.ValidateIdentifier("schema", spec.Schema, false); err != nil {
		return err
	}
	if err := jobs.ValidateIdentifier("table", spec.Table, true); err != nil {
		return err
	}
	switch spec.WriteSemantics {
	case jobs.WriteSemanticsAppend, jobs.WriteSemanticsMergeUpsert, jobs.WriteSemanticsReplacePartition:
	default:
		return fmt.Errorf("unsupported write_semantics %q", spec.WriteSemantics)
	}
	if spec.WriteSemantics == jobs.WriteSemanticsMergeUpsert {
		if len(spec.MergeKeys) == 0 {
			return fmt.Errorf("merge_upsert requires merge_keys")
		}
		for i, k := range spec.MergeKeys {
			if err := jobs.ValidateIdentifier(fmt.Sprintf("merge_keys[%d]", i), k, true); err != nil {
				return err
			}
		}
	}
	if spec.WriteSemantics == jobs.WriteSemanticsReplacePartition {
		if err := jobs.ValidateIdentifier("partition_column", spec.PartitionColumn, true); err != nil {
			return fmt.Errorf("replace_partition requires a valid partition_column: %w", err)
		}
	}
	for i, c := range spec.Columns {
		if err := jobs.ValidateIdentifier(fmt.Sprintf("columns[%d]", i), c, true); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks connectivity, the target table, and requested columns.
func (d *Destination) Validate(ctx context.Context, spec connectors.WriteSpec) error {
	merged := d.mergedSpec(spec)
	if err := validateWriteSpec(merged); err != nil {
		return err
	}

	var one int
	if err := d.pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("postgres destination: connectivity: %w", err)
	}

	target := tableName(merged.Schema, merged.Table)
	rows, err := d.pool.Query(ctx, "SELECT * FROM "+target+" LIMIT 0")
	if err != nil {
		return fmt.Errorf("postgres destination: cannot read target %s.%s (check table + SELECT permission): %w",
			merged.Schema, merged.Table, err)
	}
	rows.Close()

	// Every merge key and requested column must exist on the target.
	wanted := map[string]bool{}
	for _, k := range merged.MergeKeys {
		wanted[k] = true
	}
	for _, c := range merged.Columns {
		wanted[c] = true
	}
	if merged.PartitionColumn != "" {
		wanted[merged.PartitionColumn] = true
	}
	for col := range wanted {
		var exists bool
		if err := d.pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = $1 AND table_name = $2 AND column_name = $3
			)`, merged.Schema, merged.Table, col).Scan(&exists); err != nil {
			return fmt.Errorf("postgres destination: inspect schema: %w", err)
		}
		if !exists {
			return fmt.Errorf("postgres destination: column %q not found on %s.%s", col, merged.Schema, merged.Table)
		}
	}
	return nil
}

// Prepare creates the batch-log table. Idempotent.
func (d *Destination) Prepare(ctx context.Context, spec connectors.WriteSpec) error {
	merged := d.mergedSpec(spec)
	if err := jobs.ValidateIdentifier("schema", merged.Schema, false); err != nil {
		return err
	}
	_, err := d.pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		batch_id TEXT PRIMARY KEY,
		run_id TEXT,
		partition_id TEXT,
		source_count BIGINT NOT NULL DEFAULT 0,
		destination_count BIGINT NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'committed',
		committed_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`, BatchLogTableName(merged.Schema)))
	if err != nil {
		return fmt.Errorf("postgres destination: create batch log: %w", err)
	}
	return nil
}

func shortHash(s string) string {
	// FNV-1a 32; used only to generate a short temp-table suffix.
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return fmt.Sprintf("%08x", h)
}

func collectColumns(batch connectors.Batch, spec connectors.WriteSpec) ([]string, error) {
	if len(spec.Columns) > 0 {
		out := make([]string, 0, len(spec.Columns))
		for i, c := range spec.Columns {
			if err := jobs.ValidateIdentifier(fmt.Sprintf("columns[%d]", i), c, true); err != nil {
				return nil, err
			}
			out = append(out, c)
		}
		return out, nil
	}
	seen := map[string]bool{}
	var cols []string
	for _, rec := range batch.Records {
		for k := range rec {
			if strings.HasPrefix(k, "_") {
				continue // internal metadata (e.g. _reflow_batch_id)
			}
			if err := jobs.ValidateIdentifier("record column", k, true); err != nil {
				return nil, err
			}
			if !seen[k] {
				seen[k] = true
				cols = append(cols, k)
			}
		}
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("batch has no columns")
	}
	return cols, nil
}

// WriteBatch applies one batch atomically, keyed by batchID.
func (d *Destination) WriteBatch(ctx context.Context, batch connectors.Batch, idempotencyKey string) (connectors.WriteResult, error) {
	merged := d.mergedSpec(connectors.WriteSpec{})
	batchID := idempotencyKey
	if batchID == "" {
		batchID = batch.ID
	}
	if batchID == "" {
		return connectors.WriteResult{}, fmt.Errorf("postgres destination: batch ID (idempotency key) is required")
	}
	if err := validateWriteSpec(merged); err != nil {
		return connectors.WriteResult{}, err
	}
	if len(batch.Records) == 0 {
		return connectors.WriteResult{BatchID: batchID, Verified: true}, nil
	}

	logTable := BatchLogTableName(merged.Schema)
	var prior int
	err := d.pool.QueryRow(ctx, `SELECT destination_count FROM `+logTable+` WHERE batch_id = $1`, batchID).Scan(&prior)
	switch {
	case err == nil:
		return connectors.WriteResult{
			BatchID:          batchID,
			SourceCount:      batch.SourceCount,
			DestinationCount: prior,
			Verified:         true,
			Duplicate:        true,
		}, nil
	case errors.Is(err, pgx.ErrNoRows):
	default:
		return connectors.WriteResult{}, fmt.Errorf("postgres destination: replay check: %w", err)
	}

	columns, err := collectColumns(batch, merged)
	if err != nil {
		return connectors.WriteResult{}, err
	}

	target := tableName(merged.Schema, merged.Table)
	staging := "_reflow_stage_" + shortHash(batchID)

	// Pin one session for the temp table, COPY, target write, marker, and
	// commit. A temp table is session-scoped, so it must not be issued through
	// the pool's load balancer.
	conn, err := d.pool.Acquire(ctx)
	if err != nil {
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: acquire connection: %w", err))
	}
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: begin: %w", err))
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := tx.Exec(ctx, fmt.Sprintf(
		"CREATE TEMP TABLE %s (LIKE %s) ON COMMIT DROP", QuoteIdent(staging), target)); err != nil {
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: create staging table: %w", err))
	}

	rows := make([][]any, 0, len(batch.Records))
	for _, rec := range batch.Records {
		row := make([]any, len(columns))
		for i, c := range columns {
			row[i] = rec[c]
		}
		rows = append(rows, row)
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{staging}, columns, pgx.CopyFromRows(rows)); err != nil {
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: copy into staging: %w", err))
	}

	if merged.WriteSemantics == jobs.WriteSemanticsReplacePartition {
		if !containsColumn(columns, merged.PartitionColumn) {
			return connectors.WriteResult{}, fmt.Errorf(
				"postgres destination: partition_column %q must be included in the written columns", merged.PartitionColumn)
		}
		if _, err := tx.Exec(ctx, buildDeletePartitionSQL(target, staging, merged.PartitionColumn)); err != nil {
			return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: replace partition: %w", err))
		}
	}

	applySQL, err := buildApplySQL(target, staging, columns, merged)
	if err != nil {
		return connectors.WriteResult{}, err
	}
	if _, err := tx.Exec(ctx, applySQL); err != nil {
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: apply batch: %w", err))
	}

	if _, err := tx.Exec(ctx, `INSERT INTO `+logTable+`
		(batch_id, run_id, partition_id, source_count, destination_count, status)
		VALUES ($1, $2, $3, $4, $5, 'committed')`,
		batchID, batch.RunID, batch.PartitionID, len(batch.Records), len(batch.Records)); err != nil {
		_ = tx.Rollback(context.Background())
		// A concurrent worker may have committed the same batch.
		if recon, rerr := d.Reconcile(ctx, batchID); rerr == nil && recon.Committed {
			return connectors.WriteResult{
				BatchID:          batchID,
				SourceCount:      batch.SourceCount,
				DestinationCount: recon.DestinationCount,
				Verified:         true,
				Duplicate:        true,
			}, nil
		}
		return connectors.WriteResult{}, wrapPgError(fmt.Errorf("postgres destination: record batch marker: %w", err))
	}

	if err := tx.Commit(ctx); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("%w: postgres commit reply lost; reconciliation required: %v",
			connectors.ErrUncertain, err)
	}

	return connectors.WriteResult{
		BatchID:          batchID,
		SourceCount:      batch.SourceCount,
		DestinationCount: len(batch.Records),
		Verified:         true,
	}, nil
}

func containsColumn(columns []string, want string) bool {
	for _, c := range columns {
		if c == want {
			return true
		}
	}
	return false
}

// buildDeletePartitionSQL removes every target row whose partition value also
// appears in the staged batch. It is intentionally driven by the staging table
// so the operator cannot accidentally delete an unrelated partition.
func buildDeletePartitionSQL(target, staging, partitionColumn string) string {
	return fmt.Sprintf(
		"DELETE FROM %s WHERE %s IN (SELECT DISTINCT %s FROM %s)",
		target, QuoteIdent(partitionColumn), QuoteIdent(partitionColumn), QuoteIdent(staging))
}

func buildApplySQL(target, staging string, columns []string, spec connectors.WriteSpec) (string, error) {
	colList := quoteColumns(columns)
	if spec.WriteSemantics == jobs.WriteSemanticsAppend ||
		spec.WriteSemantics == jobs.WriteSemanticsReplacePartition {
		return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s",
			target, colList, colList, QuoteIdent(staging)), nil
	}

	keys := make([]string, 0, len(spec.MergeKeys))
	keySet := map[string]bool{}
	for _, k := range spec.MergeKeys {
		if err := jobs.ValidateIdentifier("merge_key", k, true); err != nil {
			return "", err
		}
		keys = append(keys, QuoteIdent(k))
		keySet[k] = true
	}
	var updates []string
	for _, c := range columns {
		if keySet[c] {
			continue
		}
		updates = append(updates, fmt.Sprintf("%s = EXCLUDED.%s", QuoteIdent(c), QuoteIdent(c)))
	}
	conflict := "ON CONFLICT (" + strings.Join(keys, ", ") + ") "
	if len(updates) == 0 {
		conflict += "DO NOTHING"
	} else {
		conflict += "DO UPDATE SET " + strings.Join(updates, ", ")
	}
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s %s",
		target, colList, colList, QuoteIdent(staging), conflict), nil
}

func quoteColumns(cols []string) string {
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		out = append(out, QuoteIdent(c))
	}
	return strings.Join(out, ", ")
}

// Reconcile reports whether batchID committed.
func (d *Destination) Reconcile(ctx context.Context, batchID string) (connectors.ReconcileResult, error) {
	merged := d.mergedSpec(connectors.WriteSpec{})
	var destCount int
	var status string
	err := d.pool.QueryRow(ctx, `SELECT status, destination_count FROM `+BatchLogTableName(merged.Schema)+` WHERE batch_id = $1`, batchID).
		Scan(&status, &destCount)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return connectors.ReconcileResult{BatchID: batchID, Committed: false, Status: "not_committed"}, nil
	case err != nil:
		return connectors.ReconcileResult{BatchID: batchID, Status: "unknown", Detail: err.Error()},
			fmt.Errorf("%w: postgres reconciliation query failed", connectors.ErrUncertain)
	}
	return connectors.ReconcileResult{
		BatchID:          batchID,
		Committed:        status == "committed",
		DestinationCount: destCount,
		Status:           status,
	}, nil
}

// Close releases the pool if owned.
func (d *Destination) Close(context.Context) error {
	if d.ownsPool && d.pool != nil {
		d.pool.Close()
	}
	return nil
}

// wrapPgError classifies PostgreSQL SQLSTATEs so the engine retries only what
// is safe and fails fast on data/configuration errors.
func wrapPgError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "08"), // connection exception
			strings.HasPrefix(pgErr.Code, "40"), // transaction rollback
			strings.HasPrefix(pgErr.Code, "53"), // insufficient resources
			strings.HasPrefix(pgErr.Code, "57"): // operator intervention
			return fmt.Errorf("%w: %v", connectors.ErrRetryable, err)
		case strings.HasPrefix(pgErr.Code, "22"), // data exception
			strings.HasPrefix(pgErr.Code, "23"), // integrity constraint violation
			strings.HasPrefix(pgErr.Code, "42"): // syntax / access rule
			return fmt.Errorf("%w: %v", connectors.ErrPermanent, err)
		}
	}
	return err
}

var _ connectors.Destination = (*Destination)(nil)
