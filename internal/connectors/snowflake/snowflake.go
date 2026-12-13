// Package snowflake implements an idempotent Snowflake Destination.
//
// Write path per batch (supported modes: append, merge_upsert):
//
//  1. Replay check against REFLOW_BATCH_LOG keyed by deterministic batch ID.
//  2. Create a per-batch temporary staging table shaped like the target.
//  3. Write a CSV to a local temp file; PUT it to the table's internal stage.
//  4. COPY INTO staging (typed column list; header skipped).
//  5. In a transaction: append or MERGE staging -> target (merge keys
//     deduplicated; last row per key wins), insert REFLOW_BATCH_LOG marker.
//  6. ROLLBACK on any error; otherwise COMMIT. Retry replays harmlessly.
//
// replace_partition validation is accepted at config level but returns
// ErrUnsupported at runtime in v1.
//
// NOTE: compile-checked; not integration-tested against a live Snowflake
// account in this environment. Real-account verification is a release gate.
package snowflake

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	sf "github.com/snowflakedb/gosnowflake"

	"github.com/HalxDocs/reflow/internal/connectors"
)

// Write semantics.
const (
	SemanticsAppend           = "append"
	SemanticsMergeUpsert      = "merge_upsert"
	SemanticsReplacePartition = "replace_partition"
)

// Destination writes batches to Snowflake.
type Destination struct {
	db     *sql.DB
	owns   bool
	spec   connectors.WriteSpec
	tmpDir string
}

// ConnectionConfig holds non-secret Snowflake connection parameters.
// Password is passed separately (resolved from secret_ref at runtime); it is
// never stored in config_json or logs.
type ConnectionConfig struct {
	Account   string `json:"account"`
	User      string `json:"user"`
	Role      string `json:"role,omitempty"`
	Warehouse string `json:"warehouse,omitempty"`
	Database  string `json:"database,omitempty"`
	Schema    string `json:"schema,omitempty"`
	AuthType  string `json:"auth_type,omitempty"` // password (default); key-pair reserved
}

// BuildDSN constructs a Snowflake DSN. password comes from a secret manager.
func BuildDSN(cfg ConnectionConfig, password string) (string, error) {
	if cfg.Account == "" {
		return "", fmt.Errorf("snowflake account is required")
	}
	if cfg.User == "" {
		return "", fmt.Errorf("snowflake user is required")
	}
	if password == "" {
		return "", fmt.Errorf("snowflake password is required (resolve secret_ref; never inline)")
	}
	sfCfg := &sf.Config{
		Account:   cfg.Account,
		User:      cfg.User,
		Password:  password,
		Role:      cfg.Role,
		Warehouse: cfg.Warehouse,
		Database:  cfg.Database,
		Schema:    cfg.Schema,
	}
	dsn, err := sf.DSN(sfCfg)
	if err != nil {
		return "", fmt.Errorf("snowflake DSN: %w", err)
	}
	return dsn, nil
}

// Open connects to Snowflake and returns a destination.
func Open(ctx context.Context, cfg ConnectionConfig, password string, spec connectors.WriteSpec) (*Destination, error) {
	dsn, err := BuildDSN(cfg, password)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("snowflake", dsn)
	if err != nil {
		return nil, fmt.Errorf("snowflake: open: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("snowflake: ping: %w", err) // errors are scrubbed before logging
	}
	return &Destination{db: db, owns: true, spec: spec}, nil
}

// NewDestinationFromDB wraps an existing *sql.DB. For tests.
func NewDestinationFromDB(db *sql.DB, spec connectors.WriteSpec) *Destination {
	return &Destination{db: db, owns: false, spec: spec}
}

func (d *Destination) mergedSpec(spec connectors.WriteSpec) connectors.WriteSpec {
	out := d.spec
	if spec.Table != "" {
		out.Table = spec.Table
	}
	if spec.Schema != "" {
		out.Schema = spec.Schema
	}
	if spec.Database != "" {
		out.Database = spec.Database
	}
	if spec.StagingSchema != "" {
		out.StagingSchema = spec.StagingSchema
	}
	if len(spec.MergeKeys) > 0 {
		out.MergeKeys = spec.MergeKeys
	}
	if spec.WriteSemantics != "" {
		out.WriteSemantics = spec.WriteSemantics
	}
	if out.WriteSemantics == "" {
		out.WriteSemantics = SemanticsMergeUpsert
	}
	if out.StagingSchema == "" {
		out.StagingSchema = out.Schema
	}
	if len(spec.Columns) > 0 {
		out.Columns = spec.Columns
	}
	return out
}

func shortHash(s string) string {
	// FNV-1a 32; sufficient for generated temp identifiers.
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return strconv.FormatUint(uint64(h), 16)
}

// Validate checks connectivity, permissions, and schema compatibility.
func (d *Destination) Validate(ctx context.Context, spec connectors.WriteSpec) error {
	merged := d.mergedSpec(spec)
	if err := validateIdent("table", merged.Table, true); err != nil {
		return err
	}
	if err := validateIdent("schema", merged.Schema, false); err != nil {
		return err
	}
	if err := validateIdent("database", merged.Database, false); err != nil {
		return err
	}
	for i, k := range merged.MergeKeys {
		if err := validateIdent(fmt.Sprintf("merge_keys[%d]", i), k, true); err != nil {
			return err
		}
	}
	switch merged.WriteSemantics {
	case SemanticsAppend, SemanticsMergeUpsert:
	case SemanticsReplacePartition:
		return fmt.Errorf("%w: replace_partition is not implemented in v1", connectors.ErrUnsupported)
	default:
		return fmt.Errorf("unsupported write_semantics %q", merged.WriteSemantics)
	}
	if merged.WriteSemantics == SemanticsMergeUpsert && len(merged.MergeKeys) == 0 {
		return fmt.Errorf("merge_upsert requires merge_keys")
	}

	var one int
	if err := d.db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("snowflake validate: connectivity: %w", err)
	}
	target := QualifiedName(merged.Database, merged.Schema, merged.Table)
	rows, err := d.db.QueryContext(ctx, "SELECT * FROM "+target+" WHERE 1=0")
	if err != nil {
		return fmt.Errorf("snowflake validate: cannot read target %s (check table + SELECT permission): %w", merged.Table, err)
	}
	rows.Close()

	// Schema compatibility: every merge key + requested column must exist.
	wanted := map[string]bool{}
	for _, k := range merged.MergeKeys {
		wanted[strings.ToUpper(k)] = true
	}
	for _, c := range merged.Columns {
		if err := validateIdent("column", c, true); err != nil {
			return err
		}
		wanted[strings.ToUpper(c)] = true
	}
	if len(wanted) > 0 {
		schemaName := strings.ToUpper(merged.Schema)
		if schemaName == "" {
			schemaName = "PUBLIC"
		}
		tableName := strings.ToUpper(merged.Table)
		query := `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`
		args := []any{schemaName, tableName}
		if merged.Database != "" {
			query = `SELECT COLUMN_NAME FROM ` + QuoteIdent(strings.ToUpper(merged.Database)) + `.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`
		}
		rows, err := d.db.QueryContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("snowflake validate: inspect schema: %w", err)
		}
		found := map[string]bool{}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			found[strings.ToUpper(name)] = true
		}
		rows.Close()
		for k := range wanted {
			if !found[k] {
				return fmt.Errorf("snowflake validate: column %q not found on target %s", k, merged.Table)
			}
		}
	}
	return nil
}

// Prepare creates the reconciliation log table (idempotent).
func (d *Destination) Prepare(ctx context.Context, spec connectors.WriteSpec) error {
	merged := d.mergedSpec(spec)
	schema := merged.StagingSchema
	if schema == "" {
		schema = merged.Schema
	}
	if _, err := d.db.ExecContext(ctx, BuildBatchLogTableSQL(schema)); err != nil {
		return fmt.Errorf("snowflake prepare: create batch log: %w", err)
	}
	return nil
}

func collectColumns(batch connectors.Batch, spec connectors.WriteSpec) ([]string, error) {
	if len(spec.Columns) > 0 {
		var out []string
		for i, c := range spec.Columns {
			if err := validateIdent(fmt.Sprintf("columns[%d]", i), c, true); err != nil {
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
				continue
			}
			if err := validateIdent("record column", k, true); err != nil {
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

func csvValue(v any) (string, error) {
	switch t := v.(type) {
	case nil:
		return "", nil
	case string:
		return t, nil
	case []byte:
		return string(t), nil
	case bool:
		return strconv.FormatBool(t), nil
	case int:
		return strconv.Itoa(t), nil
	case int8, int16, int32, int64:
		return fmt.Sprint(t), nil
	case uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(t), nil
	case float32:
		return strconv.FormatFloat(float64(t), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64), nil
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano), nil
	case fmt.Stringer:
		return t.String(), nil
	default:
		// Numbers from pgx etc.; render canonically.
		return fmt.Sprint(t), nil
	}
}

// WriteBatch applies batch atomically, keyed by idempotencyKey (batch ID).
func (d *Destination) WriteBatch(ctx context.Context, batch connectors.Batch, idempotencyKey string) (connectors.WriteResult, error) {
	merged := d.mergedSpec(connectors.WriteSpec{})
	batchID := idempotencyKey
	if batchID == "" {
		batchID = batch.ID
	}
	if batchID == "" {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: batch ID (idempotency key) is required")
	}
	if len(batch.Records) == 0 {
		return connectors.WriteResult{BatchID: batchID, Verified: true}, nil
	}

	schema := merged.Schema
	if schema == "" {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: schema is required")
	}
	logSchema := merged.StagingSchema
	if logSchema == "" {
		logSchema = schema
	}
	// Replay check: already committed batch replays harmlessly.
	var priorCount int
	err := d.db.QueryRowContext(ctx, BuildReplayCheckSQL(logSchema), batchID).Scan(&priorCount)
	switch {
	case err == nil:
		return connectors.WriteResult{
			BatchID:          batchID,
			SourceCount:      batch.SourceCount,
			DestinationCount: priorCount,
			Verified:         true,
			Duplicate:        true,
		}, nil
	case err == sql.ErrNoRows:
	default:
		return connectors.WriteResult{}, fmt.Errorf("snowflake: replay check failed: %w", err)
	}

	if merged.WriteSemantics == SemanticsReplacePartition {
		return connectors.WriteResult{}, fmt.Errorf("%w: replace_partition is not implemented in v1", connectors.ErrUnsupported)
	}
	if merged.WriteSemantics != SemanticsAppend && merged.WriteSemantics != SemanticsMergeUpsert {
		return connectors.WriteResult{}, fmt.Errorf("%w: write_semantics %q", connectors.ErrUnsupported, merged.WriteSemantics)
	}

	columns, err := collectColumns(batch, merged)
	if err != nil {
		return connectors.WriteResult{}, err
	}
	if merged.WriteSemantics == SemanticsMergeUpsert {
		if len(merged.MergeKeys) == 0 {
			return connectors.WriteResult{}, fmt.Errorf("merge_upsert requires merge_keys")
		}
	}

	hash := shortHash(batchID)
	stagingName := "REFLOW_STAGE_" + strings.ToUpper(hash)
	fileName := "reflow_" + hash + ".csv"

	// Pin one pooled connection for the whole batch. Snowflake temporary
	// tables, table stages (PUT/COPY), transactions, and LAST_QUERY_ID() are
	// all session-scoped; issuing them through *sql.DB may use a different
	// session for each statement. A dedicated *sql.Conn is the only way to
	// make this sequence correct.
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: acquire session: %w", err)
	}
	defer conn.Close()

	// --- Write local CSV -----------------------------------------------------
	tmpDir, err := os.MkdirTemp(d.tmpDir, "reflow-batch-*")
	if err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	csvPath := filepath.Join(tmpDir, fileName)
	f, err := os.Create(csvPath)
	if err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: create staging csv: %w", err)
	}
	w := csv.NewWriter(f)
	// Header row; COPY uses explicit column list + SKIP_HEADER=1.
	if err := w.Write(columns); err != nil {
		f.Close()
		return connectors.WriteResult{}, err
	}
	for _, rec := range batch.Records {
		row := make([]string, len(columns))
		for i, c := range columns {
			s, err := csvValue(rec[c])
			if err != nil {
				f.Close()
				return connectors.WriteResult{}, err
			}
			row[i] = s
		}
		if err := w.Write(row); err != nil {
			f.Close()
			return connectors.WriteResult{}, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return connectors.WriteResult{}, err
	}
	if err := f.Close(); err != nil {
		return connectors.WriteResult{}, err
	}

	// --- Staging + COPY --------------------------------------------------------
	stageSchema := merged.StagingSchema
	if stageSchema == "" {
		stageSchema = schema
	}

	stagingSQL, err := BuildStagingTableSQL(stageSchema, stagingName, merged.Database, schema, merged.Table)
	if err != nil {
		return connectors.WriteResult{}, err
	}
	if _, err := conn.ExecContext(ctx, stagingSQL); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: create staging table: %w", err)
	}

	// PUT to table-internal stage (@%staging).
	putSQL := fmt.Sprintf("PUT file://%s @%%%s AUTO_COMPRESS=FALSE OVERWRITE=TRUE", csvPath, QuoteIdent(stagingName))
	if _, err := conn.ExecContext(ctx, putSQL); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: PUT staged file: %w", err)
	}

	copySQL, err := BuildCopySQL(stageSchema, stagingName, columns, fileName)
	if err != nil {
		return connectors.WriteResult{}, err
	}
	if _, err := conn.ExecContext(ctx, copySQL); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: COPY INTO staging: %w", err)
	}
	loadID := queryLastID(ctx, conn)

	// --- Transactional apply + batch-log marker -------------------------------
	var applySQL string
	if merged.WriteSemantics == SemanticsMergeUpsert {
		applySQL, err = BuildMergeUpsertSQL(merged.Database, schema, merged.Table, stageSchema, stagingName, merged.MergeKeys, columns)
	} else {
		applySQL, err = BuildAppendSQL(merged.Database, schema, merged.Table, stageSchema, stagingName, columns)
	}
	if err != nil {
		return connectors.WriteResult{}, err
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: begin transaction: %w", err)
	}
	// Rollback is a no-op after a successful Commit.
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, applySQL); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("snowflake: apply batch to target: %w", err)
	}
	queryID := queryLastID(ctx, tx)

	insertLog := BuildInsertBatchLogSQL(logSchema)
	destCount := len(batch.Records)
	if _, err := tx.ExecContext(ctx, insertLog, batchID, batch.RunID, batch.PartitionID, batch.SourceCount, destCount, loadID, queryID); err != nil {
		_ = tx.Rollback()
		// A concurrent worker may have committed this batch; check replay.
		if recon, rerr := d.Reconcile(ctx, batchID); rerr == nil && recon.Committed {
			return connectors.WriteResult{
				BatchID:          batchID,
				SourceCount:      batch.SourceCount,
				DestinationCount: recon.DestinationCount,
				Verified:         true,
				Duplicate:        true,
				LoadID:           loadID,
				QueryID:          queryID,
			}, nil
		}
		return connectors.WriteResult{}, fmt.Errorf("snowflake: record batch marker: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return connectors.WriteResult{}, fmt.Errorf("%w: commit response lost; reconciliation required: %v", connectors.ErrUncertain, err)
	}

	return connectors.WriteResult{
		BatchID:          batchID,
		SourceCount:      batch.SourceCount,
		DestinationCount: destCount,
		LoadID:           loadID,
		QueryID:          queryID,
		Verified:         true,
	}, nil
}

// queryRower is satisfied by both *sql.Conn and *sql.Tx. Passing the session
// explicitly keeps LAST_QUERY_ID() on the same Snowflake session as the
// statement it is reporting on.
type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func queryLastID(ctx context.Context, q queryRower) string {
	var id string
	if err := q.QueryRowContext(ctx, "SELECT LAST_QUERY_ID()").Scan(&id); err != nil {
		return ""
	}
	return id
}

// Reconcile checks the batch-log for a committed batch ID.
func (d *Destination) Reconcile(ctx context.Context, batchID string) (connectors.ReconcileResult, error) {
	merged := d.mergedSpec(connectors.WriteSpec{})
	schema := merged.StagingSchema
	if schema == "" {
		schema = merged.Schema
	}
	if schema == "" {
		return connectors.ReconcileResult{}, fmt.Errorf("snowflake: schema is required")
	}
	var status string
	var sourceCount, destCount int
	err := d.db.QueryRowContext(ctx, BuildReconcileSQL(schema), batchID).Scan(&status, &sourceCount, &destCount)
	switch {
	case err == sql.ErrNoRows:
		return connectors.ReconcileResult{BatchID: batchID, Committed: false, Status: "not_committed"}, nil
	case err != nil:
		return connectors.ReconcileResult{BatchID: batchID, Status: "unknown", Detail: err.Error()},
			fmt.Errorf("%w: reconciliation query failed", connectors.ErrUncertain)
	}
	committed := status == "committed"
	return connectors.ReconcileResult{
		BatchID:          batchID,
		Committed:        committed,
		DestinationCount: destCount,
		Status:           status,
	}, nil
}

// Close closes the database if owned.
func (d *Destination) Close(context.Context) error {
	if d.owns && d.db != nil {
		return d.db.Close()
	}
	return nil
}

var _ connectors.Destination = (*Destination)(nil)
