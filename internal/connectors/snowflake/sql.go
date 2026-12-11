package snowflake

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/HalxDocs/reflow/internal/jobs"
)

// QuoteIdent quotes a validated Snowflake identifier. We require identifiers
// match jobs.ValidateIdentifier (letters/digits/underscore) and quote anyway.
func QuoteIdent(s string) string {
	return `"` + strings.ReplaceAll(strings.ToUpper(s), `"`, `""`) + `"`
}

// QualifiedName renders [database.][schema.]table with quoted parts.
func QualifiedName(database, schema, table string) string {
	var parts []string
	if database != "" {
		parts = append(parts, QuoteIdent(database))
	}
	if schema != "" {
		parts = append(parts, QuoteIdent(schema))
	}
	parts = append(parts, QuoteIdent(table))
	return strings.Join(parts, ".")
}

func validateIdent(field, value string, required bool) error {
	return jobs.ValidateIdentifier(field, value, required)
}

// fileNameRe permits safe generated file names (no path separators / spaces).
var fileNameRe = regexp.MustCompile(`^[A-Za-z0-9_.\-]+$`)

func validateFileName(field, name string) error {
	if name == "" {
		return fmt.Errorf("%s is required", field)
	}
	if !fileNameRe.MatchString(name) {
		return fmt.Errorf("%s %q is not a safe file name", field, name)
	}
	return nil
}

// BatchLogTableName returns the batch-log table for reconciliation.
func BatchLogTableName(schema string) string { return QualifiedName("", schema, "REFLOW_BATCH_LOG") }

// BuildBatchLogTableSQL creates the append-only batch marker table. Replays
// and reconciliation consult it. Primary key on BATCH_ID makes replay
// detection atomic.
func BuildBatchLogTableSQL(schema string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    BATCH_ID VARCHAR(128) NOT NULL PRIMARY KEY,
    RUN_ID VARCHAR(128),
    PARTITION_ID VARCHAR(128),
    SOURCE_COUNT NUMBER(38,0) NOT NULL DEFAULT 0,
    DESTINATION_COUNT NUMBER(38,0) NOT NULL DEFAULT 0,
    LOAD_ID VARCHAR(128),
    QUERY_ID VARCHAR(128),
    STATUS VARCHAR(32) NOT NULL DEFAULT 'committed',
    COMMITTED_AT TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
)`, BatchLogTableName(schema))
}

// BuildStagingTableSQL creates a per-batch temporary staging table shaped like
// the target (no data copied). stagingName must be a validated identifier.
func BuildStagingTableSQL(schema, stagingName, targetDatabase, targetSchema, targetTable string) (string, error) {
	if err := validateIdent("schema", schema, false); err != nil {
		return "", err
	}
	if err := validateIdent("staging_name", stagingName, true); err != nil {
		return "", err
	}
	if err := validateIdent("target_database", targetDatabase, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_schema", targetSchema, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_table", targetTable, true); err != nil {
		return "", err
	}
	return fmt.Sprintf(`CREATE OR REPLACE TEMPORARY TABLE %s LIKE %s`,
		QualifiedName("", schema, stagingName),
		QualifiedName(targetDatabase, targetSchema, targetTable)), nil
}

// BuildCopySQL builds COPY INTO staging from an internal-staged CSV file.
// stageName is a validated staging identifier; columns are validated target
// columns; fileName is a generated safe file name.
func BuildCopySQL(schema, stagingName string, columns []string, fileName string) (string, error) {
	if err := validateIdent("schema", schema, false); err != nil {
		return "", err
	}
	if err := validateIdent("staging_name", stagingName, true); err != nil {
		return "", err
	}
	if err := validateFileName("file_name", fileName); err != nil {
		return "", err
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("no columns to load")
	}
	var quoted []string
	for i, c := range columns {
		if err := validateIdent(fmt.Sprintf("columns[%d]", i), c, true); err != nil {
			return "", err
		}
		quoted = append(quoted, QuoteIdent(c))
	}
	return fmt.Sprintf(
		`COPY INTO %s(%s) FROM @%%%s/%s FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1 NULL_IF = ('') EMPTY_FIELD_AS_NULL = TRUE)`,
		QualifiedName("", schema, stagingName), strings.Join(quoted, ", "), QuoteIdent(stagingName), fileName), nil
}

// BuildAppendSQL builds an append (INSERT ... SELECT) from staging.
func BuildAppendSQL(targetDatabase, targetSchema, targetTable, stagingSchema, stagingName string, columns []string) (string, error) {
	if err := validateIdent("target_database", targetDatabase, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_schema", targetSchema, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_table", targetTable, true); err != nil {
		return "", err
	}
	if err := validateIdent("staging_schema", stagingSchema, false); err != nil {
		return "", err
	}
	if err := validateIdent("staging_name", stagingName, true); err != nil {
		return "", err
	}
	var quoted []string
	for i, c := range columns {
		if err := validateIdent(fmt.Sprintf("columns[%d]", i), c, true); err != nil {
			return "", err
		}
		quoted = append(quoted, QuoteIdent(c))
	}
	if len(quoted) == 0 {
		return "", fmt.Errorf("no columns to insert")
	}
	list := strings.Join(quoted, ", ")
	selectList := strings.Join(prefixed(quoted, "S."), ", ")
	return fmt.Sprintf(`INSERT INTO %s(%s) SELECT %s FROM %s S`,
		QualifiedName(targetDatabase, targetSchema, targetTable), list, selectList,
		QualifiedName("", stagingSchema, stagingName)), nil
}

func prefixed(quoted []string, prefix string) []string {
	out := make([]string, len(quoted))
	for i, q := range quoted {
		out[i] = prefix + q
	}
	return out
}

// BuildMergeUpsertSQL builds an idempotent MERGE keyed on business keys.
// Staging is deduplicated (last row per key wins) before merge.
func BuildMergeUpsertSQL(targetDatabase, targetSchema, targetTable, stagingSchema, stagingName string, mergeKeys, columns []string) (string, error) {
	if err := validateIdent("target_database", targetDatabase, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_schema", targetSchema, false); err != nil {
		return "", err
	}
	if err := validateIdent("target_table", targetTable, true); err != nil {
		return "", err
	}
	if err := validateIdent("staging_schema", stagingSchema, false); err != nil {
		return "", err
	}
	if err := validateIdent("staging_name", stagingName, true); err != nil {
		return "", err
	}
	if len(mergeKeys) == 0 {
		return "", fmt.Errorf("merge_upsert requires merge_keys")
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("no columns to merge")
	}
	validatedKeys, err := validateCols("merge_keys", mergeKeys)
	if err != nil {
		return "", err
	}
	validatedCols, err := validateCols("columns", columns)
	if err != nil {
		return "", err
	}

	// Ensure merge keys are included in output columns.
	inCols := map[string]bool{}
	for _, c := range validatedCols {
		inCols[strings.ToUpper(c)] = true
	}
	for _, k := range validatedKeys {
		if !inCols[strings.ToUpper(k)] {
			return "", fmt.Errorf("merge key %q is not among source columns %v", k, columns)
		}
	}

	var keyConds []string
	for _, k := range validatedKeys {
		kq := QuoteIdent(k)
		keyConds = append(keyConds, "T."+kq+" = S."+kq)
	}

	var partKeys []string
	for _, k := range validatedKeys {
		partKeys = append(partKeys, QuoteIdent(k))
	}
	dedupSource := fmt.Sprintf(
		`(SELECT * FROM %s QUALIFY ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s) = 1)`,
		QualifiedName("", stagingSchema, stagingName),
		strings.Join(partKeys, ", "),
		strings.Join(partKeys, ", "))

	var setClauses []string
	var insertVals []string
	var insertCols []string
	keySet := map[string]bool{}
	for _, k := range validatedKeys {
		keySet[strings.ToUpper(k)] = true
	}
	for _, c := range validatedCols {
		cq := QuoteIdent(c)
		insertCols = append(insertCols, cq)
		insertVals = append(insertVals, "S."+cq)
		if keySet[strings.ToUpper(c)] {
			continue
		}
		setClauses = append(setClauses, cq+" = S."+cq)
	}

	matched := ""
	if len(setClauses) > 0 {
		matched = "WHEN MATCHED THEN UPDATE SET " + strings.Join(setClauses, ", ") + "\n    "
	}

	return fmt.Sprintf(`MERGE INTO %s T
    USING %s S
    ON %s
    %sWHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)`,
		QualifiedName(targetDatabase, targetSchema, targetTable),
		dedupSource,
		strings.Join(keyConds, " AND "),
		matched,
		strings.Join(insertCols, ", "),
		strings.Join(insertVals, ", ")), nil
}

func validateCols(field string, cols []string) ([]string, error) {
	out := make([]string, 0, len(cols))
	for i, c := range cols {
		if err := validateIdent(fmt.Sprintf("%s[%d]", field, i), c, true); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// BuildInsertBatchLogSQL records a committed batch for reconciliation.
func BuildInsertBatchLogSQL(schema string) string {
	return fmt.Sprintf(`INSERT INTO %s (BATCH_ID, RUN_ID, PARTITION_ID, SOURCE_COUNT, DESTINATION_COUNT, LOAD_ID, QUERY_ID, STATUS, COMMITTED_AT)
VALUES (?, ?, ?, ?, ?, ?, ?, 'committed', CURRENT_TIMESTAMP())`, BatchLogTableName(schema))
}

// BuildReconcileSQL checks whether a batch ID committed.
func BuildReconcileSQL(schema string) string {
	return fmt.Sprintf(`SELECT STATUS, SOURCE_COUNT, DESTINATION_COUNT FROM %s WHERE BATCH_ID = ?`, BatchLogTableName(schema))
}

// BuildReplayCheckSQL checks whether a batch ID already committed.
func BuildReplayCheckSQL(schema string) string {
	return fmt.Sprintf(`SELECT DESTINATION_COUNT FROM %s WHERE BATCH_ID = ?`, BatchLogTableName(schema))
}
