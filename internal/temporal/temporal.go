// Package temporal wires Reflow's BackfillWorkflow onto Temporal.
//
// Boundary (see BUILD_PLAN.md / ADR-001): Temporal owns durable run
// execution, retries, timers, signals, recovery; Reflow's PostgreSQL stores
// business-level run/batch/checkpoint truth; connector side effects live in
// activities. Workflows are deterministic: no network calls, no wall-clock
// reads (workflow.Now only), no non-determinism; all side effects are
// activities. Batch retries are safe only because supported destination
// writes are idempotent or reconcilable on deterministic batch IDs.
package temporal

import (
	"time"

	"github.com/HalxDocs/reflow/internal/jobs"
)

// Names.
const (
	BackfillWorkflowName = "BackfillWorkflow"
	TaskQueueDefault     = "reflow"
	NamespaceDefault     = "default"

	SignalPause  = "pause"
	SignalResume = "resume"
	SignalCancel = "cancel"

	PartitionDefault = "partition-0"

	ActivityValidateEndpoints  = "ValidateEndpoints"
	ActivityPlanPartitions     = "PlanPartitions"
	ActivityReadTransformWrite = "ReadTransformWrite"
	ActivityReconcileBatch     = "ReconcileBatch"
	ActivityListBatches        = "ListBatches"
	ActivityMarkRunStatus      = "MarkRunStatus"
	ActivityRecordRunEvent     = "RecordRunEvent"
)

// BackfillInput is the immutable workflow input. ConfigSnapshot was frozen at
// run creation; connections carry non-secret metadata + secret references
// (secrets are resolved inside activities, never in workflow history output).
type BackfillInput struct {
	RunID     string `json:"run_id"`
	JobID     string `json:"job_id"`
	ProjectID string `json:"project_id"`
	CreatedBy string `json:"created_by,omitempty"`

	ConfigSnapshot jobs.JobConfig `json:"config_snapshot"`

	SourceConnection      ConnectionSnapshot `json:"source_connection"`
	DestinationConnection ConnectionSnapshot `json:"destination_connection"`
}

// ConnectionSnapshot mirrors runs.ConnectionSnapshot (kept local to avoid a
// cycle); conversion happens in runs/service wiring.
type ConnectionSnapshot struct {
	ID        string         `json:"id"`
	Kind      string         `json:"kind"`
	SecretRef string         `json:"secret_ref,omitempty"`
	Config    map[string]any `json:"config_json,omitempty"`
}

// BackfillResult summarizes a completed run.
type BackfillResult struct {
	RunID               string `json:"run_id"`
	Status              string `json:"status"`
	BatchesCompleted    int    `json:"batches_completed"`
	BatchesFailed       int    `json:"batches_failed"`
	SourceCount         int64  `json:"source_count"`
	DestinationCount    int64  `json:"destination_count"`
	CheckpointPosition  string `json:"checkpoint_position,omitempty"`
	NeedsReconciliation bool   `json:"needs_reconciliation"`
	ErrorCode           string `json:"error_code,omitempty"`
	ErrorMessage        string `json:"error_message,omitempty"`
}

// Partition is a unit of work; v1 runs a single partition.
type Partition struct {
	ID  string `json:"id"`
	Key string `json:"key,omitempty"`
}

// BatchInput is one ReadTransformWrite activity call.
type BatchInput struct {
	RunID       string `json:"run_id"`
	JobID       string `json:"job_id"`
	ProjectID   string `json:"project_id"`
	PartitionID string `json:"partition_id"`
	BatchSeq    int    `json:"batch_seq"`

	ConfigSnapshot jobs.JobConfig `json:"config_snapshot"`

	SourceConnection      ConnectionSnapshot `json:"source_connection"`
	DestinationConnection ConnectionSnapshot `json:"destination_connection"`

	BatchSize int `json:"batch_size"`
}

// BatchResult reports one committed (or empty) batch.
type BatchResult struct {
	BatchID            string `json:"batch_id"`
	SourceCount        int    `json:"source_count"`
	DestinationCount   int    `json:"destination_count"`
	CheckpointPosition string `json:"checkpoint_position"`
	Duplicate          bool   `json:"duplicate"`
	Skipped            bool   `json:"skipped"` // empty page = run done for partition
}

// ReconcileBatchInput asks reconciliation for a committed batch.
type ReconcileBatchInput struct {
	RunID       string `json:"run_id"`
	BatchID     string `json:"batch_id"`
	PartitionID string `json:"partition_id"`

	DestinationConnection ConnectionSnapshot `json:"destination_connection"`
	ConfigSnapshot        jobs.JobConfig     `json:"config_snapshot"`
}

// ReconcileBatchResult mirrors connectors.ReconcileResult.
type ReconcileBatchResult struct {
	BatchID          string `json:"batch_id"`
	Committed        bool   `json:"committed"`
	DestinationCount int    `json:"destination_count"`
	Status           string `json:"status"`
	Detail           string `json:"detail,omitempty"`
}

// ListBatchesInput lists recorded batches for reconciliation.
type ListBatchesInput struct {
	RunID  string `json:"run_id"`
	Status string `json:"status,omitempty"`
}

// BatchSummary is a recorded batch row.
type BatchSummary struct {
	ID               string `json:"id"`
	PartitionID      string `json:"partition_id"`
	Status           string `json:"status"`
	SourceCount      int    `json:"source_count"`
	DestinationCount int    `json:"destination_count"`
}

// MarkRunStatusInput updates run status + emits an event.
type MarkRunStatusInput struct {
	RunID     string         `json:"run_id"`
	Status    string         `json:"status"`
	EventType string         `json:"event_type,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`

	SetStartedAt  bool `json:"set_started_at,omitempty"`
	SetFinishedAt bool `json:"set_finished_at,omitempty"`

	SourceCount        *int64  `json:"source_count,omitempty"`
	DestinationCount   *int64  `json:"destination_count,omitempty"`
	BatchesCompleted   *int    `json:"batches_completed,omitempty"`
	BatchesFailed      *int    `json:"batches_failed,omitempty"`
	CheckpointPosition *string `json:"checkpoint_position,omitempty"`
	ErrorCode          *string `json:"error_code,omitempty"`
	ErrorMessage       *string `json:"error_message,omitempty"`
}

// RecordRunEventInput appends a run event.
type RecordRunEventInput struct {
	RunID     string         `json:"run_id"`
	EventType string         `json:"event_type"`
	Payload   map[string]any `json:"payload,omitempty"`
}

// Error type names used with temporal.NewApplicationError; registered in
// RetryPolicy.NonRetryableErrorTypes.
const (
	ErrTypePermanent   = "Permanent"
	ErrTypeValidation  = "Validation"
	ErrTypeUnsupported = "UnsupportedOperation"
	ErrTypeUncertain   = "Uncertain"
	ErrTypeRetryable   = "Retryable"
	ErrTypeCheckpoint  = "CheckpointConflict"
)

// DefaultRetryPolicy returns bounded retries with backoff + jitter applied by
// Temporal; permanent errors are non-retryable. Uncertain outcomes are retried
// only after reconciliation inside the activity; supported writes are
// idempotent.
func DefaultRetryPolicy(maxAttempts int) *RetryPolicy {
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	return &RetryPolicy{
		InitialInterval:        time.Second,
		BackoffCoefficient:     2.0,
		MaximumInterval:        time.Minute,
		MaximumAttempts:        maxAttempts,
		NonRetryableErrorTypes: []string{ErrTypePermanent, ErrTypeValidation, ErrTypeUnsupported},
	}
}

// RetryPolicy is a thin mirror of temporal.RetryPolicy kept here so policy
// construction doesn't leak SDK types into callers; converted in workflow.go.
type RetryPolicy struct {
	InitialInterval        time.Duration
	BackoffCoefficient     float64
	MaximumInterval        time.Duration
	MaximumAttempts        int
	NonRetryableErrorTypes []string
}
