package temporal

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	sdkactivity "go.temporal.io/sdk/activity"
	sdktemporal "go.temporal.io/sdk/temporal"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	memoryconn "github.com/HalxDocs/reflow/internal/connectors/memory"
	postgresconn "github.com/HalxDocs/reflow/internal/connectors/postgres"
	snowflakeconn "github.com/HalxDocs/reflow/internal/connectors/snowflake"
	"github.com/HalxDocs/reflow/internal/engine"
	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/runs"
	"github.com/HalxDocs/reflow/internal/secrets"
)

// SourceFactory builds a connectors.Source.
type SourceFactory func(ctx context.Context, conn ConnectionSnapshot, spec connectors.ReadSpec) (connectors.Source, error)

// DestinationFactory builds a connectors.Destination.
type DestinationFactory func(ctx context.Context, conn ConnectionSnapshot, spec connectors.WriteSpec) (connectors.Destination, error)

// TransformFunc applies a deterministic transform. Identity by default.
type TransformFunc func(ctx context.Context, recs []connectors.Record) ([]connectors.Record, error)

// Activities holds activity dependencies. Safe for concurrent use.
type Activities struct {
	Runs        runs.Repository
	Checkpoints checkpoint.Store
	Secrets     secrets.Resolver
	Metrics     *observability.Registry
	Logger      *slog.Logger

	NewSource      SourceFactory
	NewDestination DestinationFactory
	Transform      TransformFunc
}

func (a *Activities) logger() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}

func (a *Activities) metrics() *observability.Registry {
	if a.Metrics != nil {
		return a.Metrics
	}
	return observability.NewRegistry()
}

func (a *Activities) transform(ctx context.Context, recs []connectors.Record) ([]connectors.Record, error) {
	if a.Transform == nil {
		return recs, nil
	}
	return a.Transform(ctx, recs)
}

func (a *Activities) source(ctx context.Context, conn ConnectionSnapshot, spec connectors.ReadSpec) (connectors.Source, error) {
	f := a.NewSource
	if f == nil {
		f = DefaultSourceFactory(a.Secrets)
	}
	return f(ctx, conn, spec)
}

func (a *Activities) destination(ctx context.Context, conn ConnectionSnapshot, spec connectors.WriteSpec) (connectors.Destination, error) {
	f := a.NewDestination
	if f == nil {
		f = DefaultDestinationFactory(a.Secrets)
	}
	return f(ctx, conn, spec)
}

// --- Spec construction --------------------------------------------------------

func connSnapshotToJobs(c ConnectionSnapshot) jobs.Connection {
	return jobs.Connection{ID: c.ID, Kind: c.Kind, SecretRef: c.SecretRef, Config: c.Config}
}

func stringVal(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func intVal(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	switch v := m[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case string:
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// ReadSpecFromConfig builds a connector read spec from job + connection.
func ReadSpecFromConfig(cfg jobs.JobConfig, conn ConnectionSnapshot) connectors.ReadSpec {
	schema := cfg.Source.Schema
	if schema == "" {
		schema = stringVal(conn.Config, "schema")
	}
	kt := cfg.Source.KeyType
	if kt == "" {
		kt = connectors.KeyTypeInteger
	}
	table := cfg.Source.Table
	keyCol := cfg.Source.KeyColumn
	if keyCol == "" {
		keyCol = "id"
	}
	bs := cfg.BatchSize
	if bs <= 0 {
		bs = 1000
	}
	return connectors.ReadSpec{
		Schema:    schema,
		Table:     table,
		KeyColumn: keyCol,
		KeyType:   kt,
		Columns:   cfg.Source.Columns,
		StartKey:  cfg.Source.StartKey,
		EndKey:    cfg.Source.EndKey,
		BatchSize: bs,
	}
}

// WriteSpecFromConfig builds a connector write spec from job + connection.
func WriteSpecFromConfig(cfg jobs.JobConfig, conn ConnectionSnapshot) connectors.WriteSpec {
	schema := cfg.Destination.Schema
	if schema == "" {
		schema = stringVal(conn.Config, "schema")
	}
	database := cfg.Destination.Database
	if database == "" {
		database = stringVal(conn.Config, "database")
	}
	stagingSchema := cfg.Destination.StagingSchema
	if stagingSchema == "" {
		stagingSchema = schema
	}
	semantics := cfg.WriteSemantics
	if semantics == "" {
		semantics = jobs.WriteSemanticsMergeUpsert
	}
	return connectors.WriteSpec{
		Database:        database,
		Schema:          schema,
		Table:           cfg.Destination.Table,
		StagingSchema:   stagingSchema,
		MergeKeys:       cfg.Destination.MergeKeys,
		WriteSemantics:  semantics,
		PartitionColumn: cfg.Destination.PartitionColumn,
		Columns:         cfg.Source.Columns,
	}
}

// BuildPostgresDSN constructs a PostgreSQL DSN from non-secret config +
// secret_ref. secret_ref resolves to a full DSN (mode=dsn, default when no
// host is set) or to a password (mode=fields / host set).
func BuildPostgresDSN(ctx context.Context, conn ConnectionSnapshot, sec secrets.Resolver) (string, error) {
	cfg := conn.Config
	if cfg == nil {
		cfg = map[string]any{}
	}
	host := stringVal(cfg, "host")
	mode := strings.ToLower(stringVal(cfg, "mode"))

	if host == "" && mode != "fields" {
		// mode=dsn: secret_ref resolves to the full DSN.
		if conn.SecretRef == "" {
			return "", fmt.Errorf("postgres connection %q: secret_ref required (resolves to DSN); or set host + secret_ref->password", conn.ID)
		}
		if sec == nil {
			return "", fmt.Errorf("postgres connection %q: secrets resolver not configured", conn.ID)
		}
		dsn, err := sec.Resolve(ctx, conn.SecretRef)
		if err != nil {
			return "", fmt.Errorf("postgres connection %q: resolve secret_ref: %w", conn.ID, err)
		}
		return dsn, nil
	}

	// mode=fields: assemble DSN from non-secret parts; secret_ref->password.
	user := stringVal(cfg, "user")
	if user == "" {
		user = os.Getenv("PGUSER")
		if user == "" {
			user = "postgres"
		}
	}
	database := stringVal(cfg, "database")
	if database == "" {
		database = "postgres"
	}
	port := intVal(cfg, "port", 5432)
	sslmode := stringVal(cfg, "sslmode")
	if sslmode == "" {
		sslmode = "prefer"
	}

	var pw string
	if conn.SecretRef != "" {
		if sec == nil {
			return "", fmt.Errorf("postgres connection %q: secrets resolver not configured", conn.ID)
		}
		var err error
		pw, err = sec.Resolve(ctx, conn.SecretRef)
		if err != nil {
			return "", fmt.Errorf("postgres connection %q: resolve secret_ref: %w", conn.ID, err)
		}
	}

	u := url.URL{
		Scheme: "postgres",
		Host:   fmt.Sprintf("%s:%d", host, port),
		Path:   "/" + database,
	}
	if pw != "" {
		u.User = url.UserPassword(user, pw)
	} else {
		u.User = url.User(user)
	}
	q := u.Query()
	q.Set("sslmode", sslmode)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// DefaultSourceFactory returns a factory supporting kind=postgres|memory.
func DefaultSourceFactory(sec secrets.Resolver) SourceFactory {
	return func(ctx context.Context, conn ConnectionSnapshot, spec connectors.ReadSpec) (connectors.Source, error) {
		switch conn.Kind {
		case "", jobs.ConnectionKindPostgres:
			dsn, err := BuildPostgresDSN(ctx, conn, sec)
			if err != nil {
				return nil, err
			}
			return postgresconn.OpenSource(ctx, dsn, spec)
		case jobs.ConnectionKindMemory:
			return memoryconn.NewSource(nil, spec.KeyColumn, spec.KeyType), nil
		default:
			return nil, sdktemporal.NewNonRetryableApplicationError(
				fmt.Sprintf("unsupported source kind %q (v1: postgres)", conn.Kind), ErrTypeUnsupported, nil)
		}
	}
}

// DefaultDestinationFactory returns a factory supporting kind=snowflake|memory.
func DefaultDestinationFactory(sec secrets.Resolver) DestinationFactory {
	return func(ctx context.Context, conn ConnectionSnapshot, spec connectors.WriteSpec) (connectors.Destination, error) {
		switch conn.Kind {
		case "", jobs.ConnectionKindSnowflake:
			cfg := conn.Config
			if cfg == nil {
				cfg = map[string]any{}
			}
			sfCfg := snowflakeconn.ConnectionConfig{
				Account:   stringVal(cfg, "account"),
				User:      stringVal(cfg, "user"),
				Role:      stringVal(cfg, "role"),
				Warehouse: stringVal(cfg, "warehouse"),
				Database:  spec.Database,
				Schema:    spec.Schema,
			}
			if sfCfg.Database == "" {
				sfCfg.Database = stringVal(cfg, "database")
			}
			if sfCfg.Schema == "" {
				sfCfg.Schema = stringVal(cfg, "schema")
			}
			if conn.SecretRef == "" {
				return nil, fmt.Errorf("snowflake connection %q: secret_ref required (resolves to password); never inline", conn.ID)
			}
			if sec == nil {
				return nil, fmt.Errorf("snowflake connection %q: secrets resolver not configured", conn.ID)
			}
			password, err := sec.Resolve(ctx, conn.SecretRef)
			if err != nil {
				return nil, fmt.Errorf("snowflake connection %q: resolve secret_ref: %w", conn.ID, err)
			}
			return snowflakeconn.Open(ctx, sfCfg, password, spec)
		case jobs.ConnectionKindMemory:
			return memoryconn.NewDestination(spec.WriteSemantics, spec.MergeKeys), nil
		default:
			return nil, sdktemporal.NewNonRetryableApplicationError(
				fmt.Sprintf("unsupported destination kind %q (v1: snowflake)", conn.Kind), ErrTypeUnsupported, nil)
		}
	}
}

// --- Shared helpers -------------------------------------------------------------

func safeErr(err error) string { return observability.SafeError(err) }

func appErr(err error, errType string, msg string) error {
	return sdktemporal.NewApplicationError(msg, errType, safeErr(err))
}

func permanent(err error, msg string) error    { return appErr(err, ErrTypePermanent, msg) }
func retryableErr(err error, msg string) error { return appErr(err, ErrTypeRetryable, msg) }
func uncertainErr(err error, msg string) error { return appErr(err, ErrTypeUncertain, msg) }

func classifiedErr(err error, msg string) error {
	switch engine.Classify(err) {
	case "permanent":
		return permanent(err, msg)
	case "uncertain":
		return uncertainErr(err, msg)
	default:
		return retryableErr(err, msg)
	}
}

func (a *Activities) recordEvent(ctx context.Context, runID, eventType string, payload map[string]any) {
	if a.Runs == nil {
		return
	}
	if err := a.Runs.AppendRunEvent(ctx, runID, eventType, observability.Scrub(payload)); err != nil {
		a.logger().Warn("append run event failed", "run_id", runID, "event_type", eventType, "error", safeErr(err))
	}
}

func (a *Activities) setRunStatus(ctx context.Context, runID string, status runs.Status, update runs.RunUpdate) error {
	if a.Runs == nil {
		return nil
	}
	s := status
	update.Status = &s
	return a.Runs.UpdateRunStatus(ctx, runID, update)
}

func (a *Activities) addProgress(ctx context.Context, runID string, sourceDelta, destDelta int64, batchCommitted bool, checkpointPosition, batchID string) {
	if a.Runs == nil {
		return
	}
	cur, err := a.Runs.GetRun(ctx, runID)
	if err != nil {
		a.logger().Warn("progress: read run failed", "run_id", runID, "error", safeErr(err))
		return
	}
	src := cur.SourceCount + sourceDelta
	dst := cur.DestinationCount + destDelta
	batchesCompleted := cur.BatchesCompleted
	if batchCommitted {
		batchesCompleted++
	}
	cp := checkpointPosition
	update := runs.RunUpdate{
		SourceCount:      &src,
		DestinationCount: &dst,
		BatchesCompleted: &batchesCompleted,
	}
	if checkpointPosition != "" {
		update.CheckpointPosition = &cp
	}
	if err := a.Runs.UpdateRunStatus(ctx, runID, update); err != nil {
		a.logger().Warn("progress: update failed", "run_id", runID, "error", safeErr(err))
	}
}

// --- Activities ------------------------------------------------------------------

// ValidateEndpoints checks source readability + destination permissions/schema.
func (a *Activities) ValidateEndpoints(ctx context.Context, in BackfillInput) error {
	spec := ReadSpecFromConfig(in.ConfigSnapshot, in.SourceConnection)
	src, err := a.source(ctx, in.SourceConnection, spec)
	if err != nil {
		return classifiedErr(err, "source connection failed")
	}
	defer func() { _ = src.Close(ctx) }()

	if _, err := src.Plan(ctx, spec); err != nil {
		return classifiedErr(err, "source validation failed")
	}

	wspec := WriteSpecFromConfig(in.ConfigSnapshot, in.DestinationConnection)
	dst, err := a.destination(ctx, in.DestinationConnection, wspec)
	if err != nil {
		return classifiedErr(err, "destination connection failed")
	}
	defer func() { _ = dst.Close(ctx) }()

	if err := dst.Validate(ctx, wspec); err != nil {
		return classifiedErr(err, "destination validation failed")
	}
	return nil
}

// PlanPartitions returns partitions. v1: single full-range partition.
func (a *Activities) PlanPartitions(ctx context.Context, in BackfillInput) ([]Partition, error) {
	spec := ReadSpecFromConfig(in.ConfigSnapshot, in.SourceConnection)
	src, err := a.source(ctx, in.SourceConnection, spec)
	if err != nil {
		return nil, classifiedErr(err, "source connection failed")
	}
	defer func() { _ = src.Close(ctx) }()
	// Reuse connector plan output when available.
	if p, err := src.Plan(ctx, spec); err == nil && len(p.Partitions) > 0 {
		var out []Partition
		for _, part := range p.Partitions {
			out = append(out, Partition{ID: part.ID, Key: part.Key})
		}
		return out, nil
	}
	return []Partition{{ID: PartitionDefault}}, nil
}

// ReadTransformWrite processes one bounded batch for a partition.
//
// Correctness (see docs/architecture/batch-protocol.md):
//  1. deterministic batch_id = sha256(run_id | partition_id | start_key |
//     start_valid | end_key)
//  2. read bounded keyset page; cursor = checkpoint.last_committed_key
//  3. deterministic transform
//  4. staging + idempotent destination write keyed by batch_id
//  5. verify; on UNCERTAIN reconcile before retrying; never blindly duplicate
//  6. only after confirmed destination outcome, advance checkpoint (monotonic,
//     versioned) + mark batch committed + emit events + update run progress
func (a *Activities) ReadTransformWrite(ctx context.Context, in BatchInput) (BatchResult, error) {
	partitionID := in.PartitionID
	if partitionID == "" {
		partitionID = PartitionDefault
	}
	keyType := in.ConfigSnapshot.Source.KeyType
	if keyType == "" {
		keyType = connectors.KeyTypeInteger
	}
	batchSize := in.BatchSize
	if batchSize <= 0 {
		batchSize = in.ConfigSnapshot.BatchSize
	}
	if batchSize <= 0 {
		batchSize = 1000
	}

	heartbeat(ctx, "start", in.BatchSeq)

	ckptKey := checkpoint.CheckpointKey{JobID: in.JobID, RunID: in.RunID, PartitionID: partitionID, KeyType: keyType}
	var cur checkpoint.Checkpoint
	if a.Checkpoints != nil {
		cur, _ = a.Checkpoints.Load(ctx, ckptKey)
	}

	cursor := engine.CursorStart()
	if cur.LastCommittedKey != nil && *cur.LastCommittedKey != "" {
		cursor = connectors.Cursor{Key: *cur.LastCommittedKey, Valid: true}
	}

	spec := ReadSpecFromConfig(in.ConfigSnapshot, in.SourceConnection)
	src, err := a.source(ctx, in.SourceConnection, spec)
	if err != nil {
		return BatchResult{}, classifiedErr(err, "source connection failed")
	}
	defer func() { _ = src.Close(ctx) }()

	batch, err := src.ReadBatch(ctx, cursor, batchSize)
	if err != nil {
		return BatchResult{}, retryableErr(err, "read batch failed")
	}
	heartbeat(ctx, "read", len(batch.Records))

	if len(batch.Records) == 0 {
		return BatchResult{Skipped: true, CheckpointPosition: cursor.Key}, nil
	}

	// Deterministic batch identity.
	startKey, startValid := "", cursor.Valid
	if cursor.Valid {
		startKey = cursor.Key
	}
	endKey := batch.NextCursor.Key
	batchID := engine.DeriveBatchID(in.RunID, partitionID, startKey, startValid, endKey)
	batch.BatchKey = endKey
	if batch.BatchKey == "" {
		batch.BatchKey = startKey
	}
	batch.ID = batchID
	batch.RunID = in.RunID
	batch.PartitionID = partitionID
	batch.Cursor = cursor
	batch.SourceCount = len(batch.Records)

	// Deterministic transform.
	transformed, err := a.transform(ctx, batch.Records)
	if err != nil {
		return BatchResult{}, permanent(err, "transform failed")
	}
	batch.Records = transformed
	batch.SourceCount = len(transformed)

	// --- Destination ----------------------------------------------------------
	wspec := WriteSpecFromConfig(in.ConfigSnapshot, in.DestinationConnection)
	dst, err := a.destination(ctx, in.DestinationConnection, wspec)
	if err != nil {
		return BatchResult{}, classifiedErr(err, "destination connection failed")
	}
	defer func() { _ = dst.Close(ctx) }()

	if err := dst.Prepare(ctx, wspec); err != nil {
		return BatchResult{}, retryableErr(err, "destination prepare failed")
	}

	attempt := activityAttempt(ctx)
	batchRec := runs.BatchRecord{
		ID:          batchID,
		RunID:       in.RunID,
		PartitionID: partitionID,
		BatchKey:    batch.BatchKey,
		Status:      runs.BatchRunning,
		Attempts:    attempt,
		SourceCount: len(batch.Records),
	}
	now := time.Now().UTC()
	batchRec.StartedAt = &now
	if a.Runs != nil {
		_ = a.Runs.InsertBatch(ctx, batchRec)
	}
	a.recordEvent(ctx, in.RunID, runs.EventBatchStarted, map[string]any{
		"batch_id": batchID, "partition_id": partitionID, "batch_key": batch.BatchKey, "source_count": len(batch.Records), "attempt": attempt,
	})

	writeResult, werr := dst.WriteBatch(ctx, batch, batchID)
	heartbeat(ctx, "write_attempted", batchID)

	// Reconciliation for uncertain / failed-after-possible-commit outcomes.
	if werr != nil {
		class := engine.Classify(werr)
		a.recordEvent(ctx, in.RunID, runs.EventRetryScheduled, map[string]any{
			"batch_id": batchID, "classification": class, "attempt": attempt, "error": safeErr(werr),
		})
		if a.Metrics != nil {
			a.Metrics.Inc(observability.MetricRetries, 1)
		}

		if class == "uncertain" || class == "retryable" {
			// Reconcile before retrying; supported retries are safe only
			// because writes are idempotent / reconcilable.
			recon, rerr := dst.Reconcile(ctx, batchID)
			a.recordEvent(ctx, in.RunID, runs.EventReconciliation, map[string]any{
				"batch_id": batchID, "committed": recon.Committed, "status": recon.Status,
				"reconcile_error": safeErr(rerr), "original_error": safeErr(werr),
			})
			if rerr == nil && recon.Committed {
				writeResult = connectors.WriteResult{
					BatchID:          batchID,
					SourceCount:      len(batch.Records),
					DestinationCount: recon.DestinationCount,
					Verified:         true,
					Duplicate:        true,
				}
				werr = nil
			} else if class == "uncertain" {
				if rerr != nil || recon.Status == "unknown" {
					// Cannot determine outcome; stop for human/automated
					// reconciliation rather than risk duplicates.
					batchRec.Status = runs.BatchNeedsReconciliation
					batchRec.ErrorCode = "uncertain_outcome"
					batchRec.ErrorMessage = safeErr(werr)
					finished := time.Now().UTC()
					batchRec.FinishedAt = &finished
					if a.Runs != nil {
						_ = a.Runs.UpdateBatch(ctx, batchRec)
					}
					a.recordEvent(ctx, in.RunID, runs.EventNeedsReconciliation, map[string]any{
						"batch_id": batchID, "error": safeErr(werr), "reconcile_error": safeErr(rerr),
					})
					a.metrics().Inc(observability.MetricBatchesFailed, 1)
					return BatchResult{}, uncertainErr(werr, "uncertain destination outcome; reconciliation required")
				}
				// Reconciliation says not committed; safe retry (idempotent).
				werr = retryableErr(werr, "retrying reconciled-not-committed batch")
			}
		}
	}

	if werr != nil {
		batchRec.Status = runs.BatchFailed
		if engine.IsUncertain(underlying(werr)) {
			batchRec.Status = runs.BatchNeedsReconciliation
		}
		batchRec.ErrorCode = engine.Classify(underlying(werr))
		batchRec.ErrorMessage = safeErr(werr)
		finished := time.Now().UTC()
		batchRec.FinishedAt = &finished
		if a.Runs != nil {
			_ = a.Runs.UpdateBatch(ctx, batchRec)
		}
		a.recordEvent(ctx, in.RunID, runs.EventBatchFailed, map[string]any{
			"batch_id": batchID, "error_code": batchRec.ErrorCode, "error": safeErr(werr), "attempt": attempt,
		})
		a.metrics().Inc(observability.MetricBatchesFailed, 1)
		return BatchResult{}, classifiedErr(werr, "write batch failed")
	}

	if !writeResult.Verified {
		// Verify destination outcome before advancing. Reconcile once.
		recon, rerr := dst.Reconcile(ctx, batchID)
		if rerr != nil || !recon.Committed {
			batchRec.Status = runs.BatchNeedsReconciliation
			batchRec.ErrorCode = "unverified"
			batchRec.ErrorMessage = safeErr(rerr)
			if a.Runs != nil {
				_ = a.Runs.UpdateBatch(ctx, batchRec)
			}
			a.recordEvent(ctx, in.RunID, runs.EventNeedsReconciliation, map[string]any{"batch_id": batchID})
			return BatchResult{}, uncertainErr(rerr, "destination outcome not verified; reconciliation required")
		}
		writeResult.Verified = true
		writeResult.DestinationCount = recon.DestinationCount
	}

	destCount := writeResult.DestinationCount
	if destCount == 0 {
		destCount = len(batch.Records)
	}

	// --- Checkpoint advance (only after confirmed destination outcome) --------
	if a.Checkpoints != nil && batch.NextCursor.Valid {
		nextKey := batch.NextCursor.Key
		nextCkpt := engine.BuildCheckpointAdvance(cur, nextKey, batchID)
		if err := a.Checkpoints.Advance(ctx, ckptKey, nextCkpt); err != nil {
			return BatchResult{}, appErr(err, ErrTypeCheckpoint, "checkpoint advance failed after confirmed write; safe retry")
		}
	}

	// --- Record batch + run progress + events -----------------------------------
	batchRec.Status = runs.BatchCommitted
	batchRec.DestinationCount = destCount
	batchRec.LoadID = writeResult.LoadID
	batchRec.QueryID = writeResult.QueryID
	finished := time.Now().UTC()
	batchRec.FinishedAt = &finished
	if a.Runs != nil {
		_ = a.Runs.UpdateBatch(ctx, batchRec)
	}
	checkpointPos := ""
	if batch.NextCursor.Valid {
		checkpointPos = batch.NextCursor.Key
	}
	a.addProgress(ctx, in.RunID, int64(len(batch.Records)), int64(destCount), true, checkpointPos, batchID)
	a.recordEvent(ctx, in.RunID, runs.EventCheckpointAdvance, map[string]any{
		"batch_id": batchID, "checkpoint_position": checkpointPos, "version": cur.Version + 1,
	})
	a.recordEvent(ctx, in.RunID, runs.EventBatchCommitted, map[string]any{
		"batch_id": batchID, "source_count": len(batch.Records), "destination_count": destCount,
		"duplicate": writeResult.Duplicate, "load_id": writeResult.LoadID, "query_id": writeResult.QueryID,
		"checkpoint_position": checkpointPos,
	})
	a.metrics().Inc(observability.MetricRecordsRead, int64(len(batch.Records)))
	a.metrics().Inc(observability.MetricRecordsWritten, int64(destCount))
	a.metrics().Inc(observability.MetricBatchesCommitted, 1)

	return BatchResult{
		BatchID:            batchID,
		SourceCount:        len(batch.Records),
		DestinationCount:   destCount,
		CheckpointPosition: checkpointPos,
		Duplicate:          writeResult.Duplicate,
	}, nil
}

func underlying(err error) error { return err }

// ReconcileBatch reconciles one batch ID against the destination.
func (a *Activities) ReconcileBatch(ctx context.Context, in ReconcileBatchInput) (ReconcileBatchResult, error) {
	wspec := WriteSpecFromConfig(in.ConfigSnapshot, in.DestinationConnection)
	dst, err := a.destination(ctx, in.DestinationConnection, wspec)
	if err != nil {
		return ReconcileBatchResult{}, classifiedErr(err, "destination connection failed")
	}
	defer func() { _ = dst.Close(ctx) }()

	recon, err := dst.Reconcile(ctx, in.BatchID)
	if err != nil {
		return ReconcileBatchResult{BatchID: in.BatchID, Status: "unknown", Detail: safeErr(err)},
			uncertainErr(err, "reconciliation query failed")
	}
	a.recordEvent(ctx, in.RunID, runs.EventReconciliation, map[string]any{
		"batch_id": in.BatchID, "committed": recon.Committed, "status": recon.Status, "trigger": "final_reconciliation",
	})
	return ReconcileBatchResult{
		BatchID:          recon.BatchID,
		Committed:        recon.Committed,
		DestinationCount: recon.DestinationCount,
		Status:           recon.Status,
		Detail:           recon.Detail,
	}, nil
}

// ListBatches lists recorded batch rows for a run.
func (a *Activities) ListBatches(ctx context.Context, in ListBatchesInput) ([]BatchSummary, error) {
	if a.Runs == nil {
		return nil, nil
	}
	rows, err := a.Runs.ListBatches(ctx, in.RunID, 10000)
	if err != nil {
		return nil, retryableErr(err, "list batches failed")
	}
	var out []BatchSummary
	for _, b := range rows {
		if in.Status != "" && string(b.Status) != in.Status {
			continue
		}
		out = append(out, BatchSummary{
			ID:               b.ID,
			PartitionID:      b.PartitionID,
			Status:           string(b.Status),
			SourceCount:      b.SourceCount,
			DestinationCount: b.DestinationCount,
		})
	}
	return out, nil
}

// MarkRunStatus updates run status + emits an event. Used by the workflow.
func (a *Activities) MarkRunStatus(ctx context.Context, in MarkRunStatusInput) error {
	status := runs.Status(in.Status)
	if !status.Valid() {
		return permanent(nil, fmt.Sprintf("invalid status %q", in.Status))
	}
	update := runs.RunUpdate{}
	if in.SetStartedAt {
		t := time.Now().UTC()
		update.StartedAt = &t
	}
	if in.SetFinishedAt {
		t := time.Now().UTC()
		update.FinishedAt = &t
	}
	update.SourceCount = in.SourceCount
	update.DestinationCount = in.DestinationCount
	update.BatchesCompleted = in.BatchesCompleted
	update.BatchesFailed = in.BatchesFailed
	update.CheckpointPosition = in.CheckpointPosition
	update.ErrorCode = in.ErrorCode
	if in.ErrorMessage != nil {
		scrubbed := safeErr(fmt.Errorf("%s", *in.ErrorMessage))
		update.ErrorMessage = &scrubbed
	}
	if err := a.setRunStatus(ctx, in.RunID, status, update); err != nil {
		return retryableErr(err, "update run status failed")
	}
	if in.EventType != "" {
		a.recordEvent(ctx, in.RunID, in.EventType, observability.Scrub(in.Payload))
	}
	return nil
}

// RecordRunEvent appends an event.
func (a *Activities) RecordRunEvent(ctx context.Context, in RecordRunEventInput) error {
	a.recordEvent(ctx, in.RunID, in.EventType, observability.Scrub(in.Payload))
	return nil
}

func heartbeat(ctx context.Context, details ...any) {
	defer func() { _ = recover() }() // no-op outside Temporal activities (tests, tools)
	sdkactivity.RecordHeartbeat(ctx, details...)
}

func activityAttempt(ctx context.Context) (attempt int) {
	attempt = 1
	defer func() { _ = recover() }()
	return int(sdkactivity.GetInfo(ctx).Attempt)
}
