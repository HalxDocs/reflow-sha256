// Package connectors defines the narrow interfaces every data source and
// destination implements. Business logic in the engine depends only on these
// contracts; vendor SDKs live in leaf packages and are injected at startup.
//
// Correctness contract (see docs/architecture/batch-protocol.md):
//
//   - Sources must support bounded, repeatable reads in stable key order.
//   - Destinations must tolerate retried attempts for the same deterministic
//     batch ID and must not create duplicate logical records for supported
//     write modes.
//   - WriteBatch returns an error wrapping ErrUncertain when it cannot
//     determine whether the destination committed; callers must Reconcile
//     before retrying blindly.
package connectors

import (
	"context"
	"errors"
)

// KeyType describes the ordering type of a stable source key column.
type KeyType string

const (
	// KeyTypeInteger is an integral ordering key (e.g. bigint primary key).
	KeyTypeInteger KeyType = "integer"
	// KeyTypeText is a lexicographic ordering key (e.g. text/uuid key).
	KeyTypeText KeyType = "text"
)

// Valid reports whether k is a supported key type.
func (k KeyType) Valid() bool {
	return k == KeyTypeInteger || k == KeyTypeText
}

// Cursor marks a position in a stable ordering. Valid is false before the
// first key; Key holds the last committed key otherwise.
type Cursor struct {
	Key   string `json:"key,omitempty"`
	Valid bool   `json:"valid"`
}

// Record is a single row. Values use ordinary Go scalar types
// (string, int64, float64, bool, nil, time.Time, []byte).
type Record map[string]any

// Batch is a bounded, repeatable chunk of source records plus stable identity.
type Batch struct {
	// ID is the deterministic idempotency identity for this batch.
	ID string `json:"id"`
	// RunID + PartitionID identify which run/partition produced the batch.
	RunID       string `json:"run_id"`
	PartitionID string `json:"partition_id"`
	// BatchKey is a stable key for this batch within the run (e.g. last key).
	BatchKey string `json:"batch_key"`
	// Cursor is the checkpoint position before reading this batch.
	Cursor Cursor `json:"cursor"`
	// NextCursor is the checkpoint position after this batch commits.
	NextCursor Cursor `json:"next_cursor"`
	// Records are the source records, in stable key order.
	Records []Record `json:"records"`
	// SourceCount is len(Records); kept explicit for reconciliation.
	SourceCount int `json:"source_count"`
}

// Plan describes what a run would process without side effects.
type Plan struct {
	Partitions       []Partition `json:"partitions"`
	EstimatedRecords *int64      `json:"estimated_records,omitempty"`
	BatchSize        int         `json:"batch_size"`
	EstimatedBatches *int64      `json:"estimated_batches,omitempty"`
	Concurrency      int         `json:"concurrency"`
	RateLimitPerSec  float64     `json:"rate_limit_per_second"`
	BatchStrategy    string      `json:"batch_strategy"`
	ConsistencyModel string      `json:"consistency_model"`
	WriteSemantics   string      `json:"write_semantics"`
	SelectedRange    string      `json:"selected_range,omitempty"`
	Risks            []string    `json:"risks,omitempty"`
}

// Partition identifies a unit of parallelism; v1 uses a single partition.
type Partition struct {
	ID       string  `json:"id"`
	Key      string  `json:"key,omitempty"`
	StartKey *Cursor `json:"start_key,omitempty"`
	EndKey   *string `json:"end_key,omitempty"`
}

// ReadSpec describes what to read from a source.
type ReadSpec struct {
	SourceName string   `json:"source_name"`
	Schema     string   `json:"schema,omitempty"`
	Table      string   `json:"table,omitempty"`
	KeyColumn  string   `json:"key_column"`
	KeyType    KeyType  `json:"key_type"`
	Columns    []string `json:"columns,omitempty"`
	OrderBy    string   `json:"order_by,omitempty"`
	StartKey   *string  `json:"start_key,omitempty"`
	EndKey     *string  `json:"end_key,omitempty"`
	BatchSize  int      `json:"batch_size"`
}

// WriteSpec describes what to write to a destination.
type WriteSpec struct {
	DestinationName string   `json:"destination_name"`
	Database        string   `json:"database,omitempty"`
	Schema          string   `json:"schema,omitempty"`
	Table           string   `json:"table,omitempty"`
	StagingSchema   string   `json:"staging_schema,omitempty"`
	MergeKeys       []string `json:"merge_keys,omitempty"`
	WriteSemantics  string   `json:"write_semantics"`
	PartitionColumn string   `json:"partition_column,omitempty"`
	Columns         []string `json:"columns,omitempty"`
}

// WriteResult reports the outcome of a single batch write.
type WriteResult struct {
	BatchID          string `json:"batch_id"`
	SourceCount      int    `json:"source_count"`
	DestinationCount int    `json:"destination_count"`
	LoadID           string `json:"load_id,omitempty"`
	QueryID          string `json:"query_id,omitempty"`
	Verified         bool   `json:"verified"`
	Duplicate        bool   `json:"duplicate"` // attempt was a replay of an already committed batch
}

// ReconcileResult reports what reconciliation discovered about a batch.
type ReconcileResult struct {
	BatchID          string `json:"batch_id"`
	Committed        bool   `json:"committed"`
	DestinationCount int    `json:"destination_count"`
	Status           string `json:"status"` // committed | not_committed | unknown
	Detail           string `json:"detail,omitempty"`
}

// Source reads bounded batches from an ordered data source.
type Source interface {
	// Plan validates readability and estimates scope without side effects.
	Plan(ctx context.Context, spec ReadSpec) (Plan, error)
	// ReadBatch reads up to limit records strictly after cursor in stable
	// key order, honoring any start/end bounds. An empty batch means done.
	ReadBatch(ctx context.Context, cursor Cursor, limit int) (Batch, error)
	// Close releases resources.
	Close(ctx context.Context) error
}

// Destination applies batches with safe-retry semantics.
type Destination interface {
	// Validate checks connectivity, permissions, schema compatibility.
	Validate(ctx context.Context, spec WriteSpec) error
	// Prepare creates staging structures / log tables as needed. Idempotent.
	Prepare(ctx context.Context, spec WriteSpec) error
	// WriteBatch applies one batch atomically where possible, keyed by
	// idempotencyKey. Repeated attempts for the same key must not create
	// duplicate logical records.
	WriteBatch(ctx context.Context, batch Batch, idempotencyKey string) (WriteResult, error)
	// Reconcile checks whether a batch ID has committed and what was applied.
	Reconcile(ctx context.Context, batchID string) (ReconcileResult, error)
	// Close releases resources.
	Close(ctx context.Context) error
}

// CheckpointKey identifies a durable checkpoint stream.
type CheckpointKey struct {
	JobID       string
	RunID       string
	PartitionID string
	KeyType     KeyType
}

// Checkpoint status values.
const (
	CheckpointPending             = "pending"
	CheckpointRunning             = "running"
	CheckpointCommitted           = "committed"
	CheckpointFailed              = "failed"
	CheckpointNeedsReconciliation = "needs-reconciliation"
)

// Checkpoint is durable per-partition progress.
type Checkpoint struct {
	JobID            string  `json:"job_id"`
	RunID            string  `json:"run_id"`
	PartitionID      string  `json:"partition_id"`
	LastCommittedKey *string `json:"last_committed_key,omitempty"`
	BatchID          *string `json:"batch_id,omitempty"`
	Version          int     `json:"version"`
	Status           string  `json:"status"`
	UpdatedAt        string  `json:"updated_at,omitempty"` // RFC3339Nano
}

// CheckpointStore persists checkpoints with monotonic, versioned advancement.
type CheckpointStore interface {
	Load(ctx context.Context, key CheckpointKey) (Checkpoint, error)
	// Advance records next after a confirmed destination outcome. It rejects
	// backwards movement and version conflicts; progress never moves backwards.
	Advance(ctx context.Context, key CheckpointKey, next Checkpoint) error
}

// Sentinel errors. Wrap with fmt.Errorf("...: %w", err) as appropriate.
var (
	// ErrUncertain marks an operation whose outcome cannot be determined.
	ErrUncertain = errors.New("outcome uncertain")
	// ErrUnsupported marks an operation a connector does not implement.
	ErrUnsupported = errors.New("unsupported operation")
	// ErrPermanent marks a failure that retrying cannot fix.
	ErrPermanent = errors.New("permanent error")
	// ErrRetryable marks a transient failure safe to retry.
	ErrRetryable = errors.New("retryable error")
	// ErrNotFound marks a missing resource.
	ErrNotFound = errors.New("not found")
	// ErrVersionConflict marks an optimistic-concurrency conflict.
	ErrVersionConflict = errors.New("version conflict")
	// ErrCheckpointBackwards marks an attempt to move a checkpoint backwards.
	ErrCheckpointBackwards = errors.New("checkpoint would move backwards")
)
