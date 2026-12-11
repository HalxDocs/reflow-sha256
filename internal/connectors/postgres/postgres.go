// Package postgres implements a read-only PostgreSQL Source connector.
//
// Reading uses keyset (seek) pagination over a stable, unique, indexed ordering
// key; it never uses naive OFFSET. Identifiers are strictly validated and
// quoted. No user-supplied raw SQL fragments are accepted. Consistency model:
// reads assume the ordered key range is repeatable (immutable key); concurrent
// mutation handling is documented (snapshot / high-water mark / immutable
// range) and must match the job's consistency_model.
package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
)

// Source reads bounded batches from PostgreSQL.
type Source struct {
	pool     *pgxpool.Pool
	ownsPool bool
	spec     connectors.ReadSpec
}

// OpenSource opens a pool and returns a source.
func OpenSource(ctx context.Context, dsn string, spec connectors.ReadSpec) (*Source, error) {
	if dsn == "" {
		return nil, fmt.Errorf("postgres source: dsn is required (resolve secret_ref outside; never log it)")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres source: open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres source: ping: %w", err)
	}
	return &Source{pool: pool, ownsPool: true, spec: spec}, nil
}

// NewSourceFromPool wraps an existing pool.
func NewSourceFromPool(pool *pgxpool.Pool, spec connectors.ReadSpec) *Source {
	return &Source{pool: pool, ownsPool: false, spec: spec}
}

func (s *Source) mergedSpec(spec connectors.ReadSpec) connectors.ReadSpec {
	out := s.spec
	if spec.KeyColumn != "" {
		out.KeyColumn = spec.KeyColumn
	}
	if spec.KeyType != "" {
		out.KeyType = spec.KeyType
	}
	if spec.Schema != "" {
		out.Schema = spec.Schema
	}
	if spec.Table != "" {
		out.Table = spec.Table
	}
	if len(spec.Columns) > 0 {
		out.Columns = spec.Columns
	}
	if spec.StartKey != nil {
		out.StartKey = spec.StartKey
	}
	if spec.EndKey != nil {
		out.EndKey = spec.EndKey
	}
	if out.KeyType == "" {
		out.KeyType = connectors.KeyTypeInteger
	}
	return out
}

// QuoteIdent quotes a validated identifier for PostgreSQL.
func QuoteIdent(s string) string {
	// Callers must validate first; we escape defensively anyway.
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func tableName(schema, table string) string {
	sc := schema
	if sc == "" {
		sc = "public"
	}
	return QuoteIdent(sc) + "." + QuoteIdent(table)
}

func keyValue(s string, kt connectors.KeyType) (any, error) {
	if kt == connectors.KeyTypeInteger {
		n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid integer key %q: %w", s, err)
		}
		return n, nil
	}
	return s, nil
}

func integerPGTypes() map[string]bool {
	return map[string]bool{"smallint": true, "integer": true, "bigint": true, "int2": true, "int4": true, "int8": true}
}
func textPGTypes() map[string]bool {
	return map[string]bool{"text": true, "character varying": true, "varchar": true, "character": true, "char": true, "citext": true, "name": true}
}

// Plan verifies readability, key type, and returns an estimate. Non-destructive.
func (s *Source) Plan(ctx context.Context, spec connectors.ReadSpec) (connectors.Plan, error) {
	merged := s.mergedSpec(spec)
	if err := validateSpec(merged); err != nil {
		return connectors.Plan{}, err
	}

	schema := merged.Schema
	if schema == "" {
		schema = "public"
	}

	// Key column existence + type.
	var dataType string
	err := s.pool.QueryRow(ctx, `
		SELECT data_type FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2 AND column_name = $3`,
		schema, merged.Table, merged.KeyColumn).Scan(&dataType)
	if err != nil {
		return connectors.Plan{}, fmt.Errorf("postgres plan: key column %s.%s.%s not found or not readable: %w",
			schema, merged.Table, merged.KeyColumn, err)
	}

	switch merged.KeyType {
	case connectors.KeyTypeInteger:
		if !integerPGTypes()[dataType] {
			return connectors.Plan{}, fmt.Errorf("postgres plan: key column type %q is not integer-ordered; choose integer key or key_type=text", dataType)
		}
	case connectors.KeyTypeText:
		if !textPGTypes()[dataType] {
			return connectors.Plan{}, fmt.Errorf("postgres plan: key column type %q is not supported text ordering (uuid ordering differs; use a text key)", dataType)
		}
	}

	// Requested non-key columns must exist.
	for _, col := range merged.Columns {
		if col == merged.KeyColumn {
			continue
		}
		var one int
		if err := s.pool.QueryRow(ctx, `
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = $1 AND table_name = $2 AND column_name = $3`,
			schema, merged.Table, col).Scan(&one); err != nil {
			return connectors.Plan{}, fmt.Errorf("postgres plan: column %q not found in %s.%s", col, schema, merged.Table)
		}
	}

	// Read permission + table existence.
	var probe int
	if err := s.pool.QueryRow(ctx, "SELECT 1 FROM "+tableName(schema, merged.Table)+" LIMIT 1").Scan(&probe); err != nil {
		// Empty table returns no rows; that's fine. Real permission errors fail.
		if !strings.Contains(err.Error(), "no rows in result set") {
			return connectors.Plan{}, fmt.Errorf("postgres plan: cannot read %s.%s: %w", schema, merged.Table, err)
		}
	}

	// Check uniqueness of the ordering key from pg_index when possible.
	var uniqueOK bool
	err = s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_index i
			JOIN pg_class c ON c.oid = i.indrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY (i.indkey)
			WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3
			  AND i.indisunique AND i.indnkeyatts = 1
		)`, schema, merged.Table, merged.KeyColumn).Scan(&uniqueOK)
	if err == nil && !uniqueOK {
		// Not fatal here; documented requirement. Caller records risk.
	}

	// Estimated count: prefer planner estimate, fall back to exact COUNT on
	// small tables. Bounded either way.
	var estimated *int64
	var reltuples float64
	if err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(c.reltuples, 0) FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2`, schema, merged.Table).Scan(&reltuples); err == nil {
		n := int64(reltuples)
		if n >= 0 {
			estimated = &n
		}
	}
	if estimated == nil {
		var exact int64
		if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM "+tableName(schema, merged.Table)).Scan(&exact); err == nil {
			estimated = &exact
		}
	}

	batchSize := merged.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	var estimatedBatches *int64
	if estimated != nil {
		b := (*estimated + int64(batchSize) - 1) / int64(batchSize)
		estimatedBatches = &b
	}

	risks := []string{}
	if !uniqueOK {
		risks = append(risks, "ordering key is not verified unique+indexed; keyset pagination requires a stable unique key")
	}
	risks = append(risks,
		"source mutation during run must match consistency_model (snapshot / high-water mark / immutable range)")

	selected := merged.Table
	if merged.StartKey != nil || merged.EndKey != nil {
		lo, hi := "", ""
		if merged.StartKey != nil {
			lo = *merged.StartKey
		}
		if merged.EndKey != nil {
			hi = *merged.EndKey
		}
		selected = fmt.Sprintf("%s key in (%s, %s)", merged.KeyColumn, lo, hi)
	}

	return connectors.Plan{
		Partitions:       []connectors.Partition{{ID: "partition-0", StartKey: &connectors.Cursor{}}},
		EstimatedRecords: estimated,
		BatchSize:        batchSize,
		EstimatedBatches: estimatedBatches,
		Concurrency:      1,
		BatchStrategy:    "keyset",
		ConsistencyModel: "immutable_range",
		SelectedRange:    selected,
		Risks:            risks,
	}, nil
}

func validateSpec(spec connectors.ReadSpec) error {
	if err := jobs.ValidateIdentifier("key_column", spec.KeyColumn, true); err != nil {
		return err
	}
	if err := jobs.ValidateIdentifier("table", spec.Table, true); err != nil {
		return err
	}
	if err := jobs.ValidateIdentifier("schema", spec.Schema, false); err != nil {
		return err
	}
	for i, col := range spec.Columns {
		if err := jobs.ValidateIdentifier(fmt.Sprintf("columns[%d]", i), col, true); err != nil {
			return err
		}
	}
	if !spec.KeyType.Valid() {
		return fmt.Errorf("key_type %q unsupported (integer|text)", spec.KeyType)
	}
	return nil
}

// ReadBatch reads up to limit records strictly after cursor in stable key order.
func (s *Source) ReadBatch(ctx context.Context, cursor connectors.Cursor, limit int) (connectors.Batch, error) {
	spec := s.spec
	if err := validateSpec(spec); err != nil {
		return connectors.Batch{}, err
	}
	if limit <= 0 {
		limit = 1000
	}

	schema := spec.Schema
	if schema == "" {
		schema = "public"
	}
	keyQ := QuoteIdent(spec.KeyColumn)
	tbl := tableName(schema, spec.Table)

	cols := keyQ
	selectExtra := map[string]bool{spec.KeyColumn: true}
	if len(spec.Columns) == 0 {
		cols = "*"
	} else {
		var quoted []string
		for _, c := range spec.Columns {
			quoted = append(quoted, QuoteIdent(c))
			selectExtra[c] = true
		}
		if !selectExtra[spec.KeyColumn] {
			quoted = append(quoted, keyQ)
		}
		cols = strings.Join(quoted, ", ")
	}

	var where []string
	var args []any

	addKeyBound := func(op, val string) error {
		kv, err := keyValue(val, spec.KeyType)
		if err != nil {
			return err
		}
		args = append(args, kv)
		where = append(where, fmt.Sprintf("%s %s $%d", keyQ, op, len(args)))
		return nil
	}

	if cursor.Valid {
		if err := addKeyBound(">", cursor.Key); err != nil {
			return connectors.Batch{}, err
		}
	} else if spec.StartKey != nil {
		if err := addKeyBound(">", *spec.StartKey); err != nil {
			return connectors.Batch{}, err
		}
	}
	if spec.EndKey != nil {
		if err := addKeyBound("<", *spec.EndKey); err != nil {
			return connectors.Batch{}, err
		}
	}

	whereClause := ""
	if len(where) > 0 {
		whereClause = " WHERE " + strings.Join(where, " AND ")
	}

	args = append(args, limit)
	query := fmt.Sprintf("SELECT %s FROM %s%s ORDER BY %s ASC LIMIT $%d", cols, tbl, whereClause, keyQ, len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return connectors.Batch{}, fmt.Errorf("postgres read: %w", err) // driver errors are scrubbed upstream before logging
	}
	defer rows.Close()

	var records []connectors.Record
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return connectors.Batch{}, fmt.Errorf("postgres read: row values: %w", err)
		}
		fds := rows.FieldDescriptions()
		rec := make(connectors.Record, len(fds))
		for i, fd := range fds {
			rec[string(fd.Name)] = vals[i]
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return connectors.Batch{}, fmt.Errorf("postgres read: %w", err)
	}

	next := cursor
	if len(records) > 0 {
		last := records[len(records)-1]
		keyVal, ok := last[spec.KeyColumn]
		if !ok {
			return connectors.Batch{}, fmt.Errorf("postgres read: key column %q not in result", spec.KeyColumn)
		}
		next = connectors.Cursor{Key: fmt.Sprint(keyVal), Valid: true}
	}

	return connectors.Batch{
		Records:     records,
		Cursor:      cursor,
		NextCursor:  next,
		SourceCount: len(records),
	}, nil
}

// Close releases pool resources if owned.
func (s *Source) Close(context.Context) error {
	if s.ownsPool && s.pool != nil {
		s.pool.Close()
	}
	return nil
}

var _ connectors.Source = (*Source)(nil)
