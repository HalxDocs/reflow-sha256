package jobs

import (
	"context"
	"time"
)

// ConnectionFilter narrows connection listings.
type ConnectionFilter struct {
	ProjectID string
	Kind      string
}

// ConnectionRepository persists connections (non-secret metadata only).
type ConnectionRepository interface {
	Create(ctx context.Context, conn Connection) error
	Get(ctx context.Context, id string) (Connection, error)
	GetByName(ctx context.Context, projectID, name string) (Connection, error)
	List(ctx context.Context, filter ConnectionFilter) ([]Connection, error)
}

// JobFilter narrows job listings.
type JobFilter struct {
	ProjectID string
	Name      string
}

// Repository persists jobs.
type Repository interface {
	Create(ctx context.Context, job Job) error
	Get(ctx context.Context, id string) (Job, error)
	GetByName(ctx context.Context, projectID, name string) (Job, error)
	List(ctx context.Context, filter JobFilter) ([]Job, error)
	Update(ctx context.Context, job Job, expectedVersion int) error
}

// AuditEvent is an append-only record of an important user action.
type AuditEvent struct {
	ID           int64          `json:"id"`
	Actor        string         `json:"actor"`
	Action       string         `json:"action"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id"`
	ProjectID    string         `json:"project_id,omitempty"`
	Metadata     map[string]any `json:"metadata_json,omitempty"`
	OccurredAt   time.Time      `json:"occurred_at"`
}

// AuditRepository appends audit events.
type AuditRepository interface {
	Append(ctx context.Context, event AuditEvent) error
	List(ctx context.Context, resourceType, resourceID string, limit int) ([]AuditEvent, error)
}
