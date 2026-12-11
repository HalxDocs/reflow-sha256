// Package runs models run lifecycle, per-batch outcomes, run events, and
// repository contracts. A run stores an immutable configuration snapshot;
// Temporal workflow history is linked, not duplicated.
package runs

import (
	"context"
	"fmt"
	"time"

	"github.com/HalxDocs/reflow/internal/jobs"
)

// Status is a run-level lifecycle status.
type Status string

const (
	StatusCreated             Status = "created"
	StatusValidated           Status = "validated"
	StatusRunning             Status = "running"
	StatusPaused              Status = "paused"
	StatusCompleted           Status = "completed"
	StatusFailed              Status = "failed"
	StatusCancelled           Status = "cancelled"
	StatusNeedsReconciliation Status = "needs-reconciliation"
)

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	switch s {
	case StatusCreated, StatusValidated, StatusRunning, StatusPaused,
		StatusCompleted, StatusFailed, StatusCancelled, StatusNeedsReconciliation:
		return true
	}
	return false
}

// BatchStatus is a per-batch lifecycle status.
type BatchStatus string

const (
	BatchPending             BatchStatus = "pending"
	BatchRunning             BatchStatus = "running"
	BatchCommitted           BatchStatus = "committed"
	BatchFailed              BatchStatus = "failed"
	BatchNeedsReconciliation BatchStatus = "needs-reconciliation"
)

// Run event types (user-facing event history + observability).
const (
	EventRunCreated          = "run_created"
	EventRunStarted          = "run_started"
	EventRunPaused           = "run_paused"
	EventRunResumed          = "run_resumed"
	EventRunCancelled        = "run_cancelled"
	EventRunCompleted        = "run_completed"
	EventRunFailed           = "run_failed"
	EventBatchStarted        = "batch_started"
	EventBatchCommitted      = "batch_committed"
	EventBatchFailed         = "batch_failed"
	EventRetryScheduled      = "retry_scheduled"
	EventReconciliation      = "reconciliation"
	EventCheckpointAdvance   = "checkpoint_advanced"
	EventNeedsReconciliation = "needs_reconciliation"
)

// Run is one immutable execution of a job.
type Run struct {
	ID                    string             `json:"id"`
	JobID                 string             `json:"job_id"`
	ProjectID             string             `json:"project_id"`
	ConfigSnapshot        jobs.JobConfig     `json:"config_snapshot"`
	SourceConnection      ConnectionSnapshot `json:"source_connection"`
	DestinationConnection ConnectionSnapshot `json:"destination_connection"`
	Status                Status             `json:"status"`
	TemporalWorkflowID    string             `json:"temporal_workflow_id"`
	TemporalRunID         string             `json:"temporal_run_id,omitempty"`
	CreatedAt             time.Time          `json:"created_at"`
	StartedAt             *time.Time         `json:"started_at,omitempty"`
	FinishedAt            *time.Time         `json:"finished_at,omitempty"`
	CreatedBy             string             `json:"created_by,omitempty"`

	SourceCount        int64  `json:"source_count"`
	DestinationCount   int64  `json:"destination_count"`
	BatchesCompleted   int    `json:"batches_completed"`
	BatchesFailed      int    `json:"batches_failed"`
	CheckpointPosition string `json:"checkpoint_position,omitempty"`

	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

// ConnectionSnapshot captures non-secret connection metadata at run creation.
// SecretRef is a reference; secrets are resolved inside activities.
type ConnectionSnapshot struct {
	ID        string         `json:"id"`
	Kind      string         `json:"kind"`
	SecretRef string         `json:"secret_ref,omitempty"`
	Config    map[string]any `json:"config_json,omitempty"`
}

// BatchRecord is durable per-batch outcome.
type BatchRecord struct {
	ID               string      `json:"id"`
	RunID            string      `json:"run_id"`
	PartitionID      string      `json:"partition_id"`
	BatchKey         string      `json:"batch_key"`
	Status           BatchStatus `json:"status"`
	Attempts         int         `json:"attempts"`
	SourceCount      int         `json:"source_count"`
	DestinationCount int         `json:"destination_count"`
	LoadID           string      `json:"load_id,omitempty"`
	QueryID          string      `json:"query_id,omitempty"`
	ErrorCode        string      `json:"error_code,omitempty"`
	ErrorMessage     string      `json:"error_message,omitempty"`
	StartedAt        *time.Time  `json:"started_at,omitempty"`
	FinishedAt       *time.Time  `json:"finished_at,omitempty"`
}

// RunEvent is append-only user-facing event history.
type RunEvent struct {
	ID         int64          `json:"id"`
	RunID      string         `json:"run_id"`
	EventType  string         `json:"event_type"`
	Payload    map[string]any `json:"payload_json,omitempty"`
	OccurredAt time.Time      `json:"occurred_at"`
}

// Repository persists runs, batch records, events.
type Repository interface {
	CreateRun(ctx context.Context, run Run) error
	GetRun(ctx context.Context, id string) (Run, error)
	ListRuns(ctx context.Context, jobID string, limit int) ([]Run, error)
	// UpdateRunStatus applies a status transition with optional fields.
	UpdateRunStatus(ctx context.Context, id string, update RunUpdate) error
	InsertBatch(ctx context.Context, batch BatchRecord) error
	UpdateBatch(ctx context.Context, batch BatchRecord) error
	ListBatches(ctx context.Context, runID string, limit int) ([]BatchRecord, error)
	AppendRunEvent(ctx context.Context, runID, eventType string, payload map[string]any) error
	ListRunEvents(ctx context.Context, runID string, limit int) ([]RunEvent, error)
}

// RunUpdate carries optional run fields for status updates.
type RunUpdate struct {
	Status             *Status
	StartedAt          *time.Time
	FinishedAt         *time.Time
	TemporalRunID      *string
	ErrorCode          *string
	ErrorMessage       *string
	SourceCount        *int64
	DestinationCount   *int64
	BatchesCompleted   *int
	BatchesFailed      *int
	CheckpointPosition *string
}

// String returns a short human description.
func (s Status) String() string { return string(s) }

// ErrInvalidTransition marks an illegal lifecycle transition.
var ErrInvalidTransition = fmt.Errorf("invalid status transition")

// ValidTransition checks run lifecycle transitions.
func ValidTransition(from, to Status) bool {
	if from == to {
		return true
	}
	switch from {
	case StatusCreated:
		return to == StatusValidated || to == StatusRunning || to == StatusCancelled || to == StatusFailed
	case StatusValidated:
		return to == StatusRunning || to == StatusCancelled || to == StatusFailed
	case StatusRunning:
		return to == StatusPaused || to == StatusCompleted || to == StatusFailed ||
			to == StatusCancelled || to == StatusNeedsReconciliation
	case StatusPaused:
		return to == StatusRunning || to == StatusCancelled || to == StatusFailed || to == StatusNeedsReconciliation
	case StatusNeedsReconciliation:
		return to == StatusRunning || to == StatusCompleted || to == StatusFailed || to == StatusCancelled
	case StatusFailed, StatusCompleted, StatusCancelled:
		return false
	}
	return false
}
