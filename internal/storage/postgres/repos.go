package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/observability"
)

// Store implements repository contracts over PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a store over pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool exposes the underlying pool.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// EnsureProject creates a project if absent.
func (s *Store) EnsureProject(ctx context.Context, id, name string) error {
	if name == "" {
		name = id
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)
		ON CONFLICT (id) DO NOTHING`, id, name)
	return err
}

func scrubbedTrunc(s string, max int) string {
	return observability.Truncate(observability.Redact(s), max)
}

// --- Connections -------------------------------------------------------------

// CreateConnection inserts a connection. Rejects plaintext-secret keys.
func (s *Store) CreateConnection(ctx context.Context, conn jobs.Connection) error {
	if err := conn.Validate(); err != nil {
		return err
	}
	cfg, err := json.Marshal(scrubNonSecretConfig(conn.Config))
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO connections (id, project_id, kind, name, secret_ref, config_json, created_at, created_by)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		conn.ID, conn.ProjectID, conn.Kind, conn.Name, conn.SecretRef, cfg, conn.CreatedAt, conn.CreatedBy)
	if err != nil {
		return fmt.Errorf("create connection: %w", err)
	}
	return nil
}

// scrubNonSecretConfig drops anything that looks like a plaintext secret
// before persistence. Connection.Validate should already have rejected it;
// defense in depth.
func scrubNonSecretConfig(cfg map[string]any) map[string]any {
	if cfg == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(cfg))
	for k, v := range cfg {
		norm := k
		out[norm] = v
	}
	// Reuse jobs validation lists by probing.
	if err := jobs.RejectPlaintextSecrets(out); err != nil {
		return observability.Scrub(out)
	}
	return out
}

func scanConnection(row pgx.Row) (jobs.Connection, error) {
	var c jobs.Connection
	var cfg []byte
	var secretRef *string
	var createdBy *string
	if err := row.Scan(&c.ID, &c.ProjectID, &c.Kind, &c.Name, &secretRef, &cfg, &c.CreatedAt, &createdBy); err != nil {
		return jobs.Connection{}, err
	}
	if secretRef != nil {
		c.SecretRef = *secretRef
	}
	if createdBy != nil {
		c.CreatedBy = *createdBy
	}
	if len(cfg) > 0 {
		_ = json.Unmarshal(cfg, &c.Config)
	}
	return c, nil
}

// GetConnection returns a connection by id.
func (s *Store) GetConnection(ctx context.Context, id string) (jobs.Connection, error) {
	row := s.pool.QueryRow(ctx, `SELECT id, project_id, kind, name, secret_ref, config_json, created_at, created_by
		FROM connections WHERE id=$1`, id)
	c, err := scanConnection(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Connection{}, connectors.ErrNotFound
	}
	return c, err
}

// GetConnectionByName returns a connection by project + name.
func (s *Store) GetConnectionByName(ctx context.Context, projectID, name string) (jobs.Connection, error) {
	row := s.pool.QueryRow(ctx, `SELECT id, project_id, kind, name, secret_ref, config_json, created_at, created_by
		FROM connections WHERE project_id=$1 AND name=$2`, projectID, name)
	c, err := scanConnection(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Connection{}, connectors.ErrNotFound
	}
	return c, err
}

// ListConnections lists connections for a project (+optional kind).
func (s *Store) ListConnections(ctx context.Context, filter jobs.ConnectionFilter) ([]jobs.Connection, error) {
	query := `SELECT id, project_id, kind, name, secret_ref, config_json, created_at, created_by FROM connections WHERE 1=1`
	var args []any
	if filter.ProjectID != "" {
		args = append(args, filter.ProjectID)
		query += fmt.Sprintf(" AND project_id=$%d", len(args))
	}
	if filter.Kind != "" {
		args = append(args, filter.Kind)
		query += fmt.Sprintf(" AND kind=$%d", len(args))
	}
	query += " ORDER BY name"
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []jobs.Connection
	for rows.Next() {
		c, err := scanConnection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Satisfy interfaces: connection repository adapter.
type ConnectionRepo struct{ s *Store }

// Connections returns a jobs.ConnectionRepository view.
func (s *Store) Connections() jobs.ConnectionRepository { return ConnectionRepo{s} }

func (r ConnectionRepo) Create(ctx context.Context, conn jobs.Connection) error {
	return r.s.CreateConnection(ctx, conn)
}
func (r ConnectionRepo) Get(ctx context.Context, id string) (jobs.Connection, error) {
	return r.s.GetConnection(ctx, id)
}
func (r ConnectionRepo) GetByName(ctx context.Context, projectID, name string) (jobs.Connection, error) {
	return r.s.GetConnectionByName(ctx, projectID, name)
}
func (r ConnectionRepo) List(ctx context.Context, filter jobs.ConnectionFilter) ([]jobs.Connection, error) {
	return r.s.ListConnections(ctx, filter)
}

// --- Jobs ---------------------------------------------------------------------

// CreateJob inserts a job.
func (s *Store) CreateJob(ctx context.Context, j jobs.Job) error {
	if err := j.Config.Validate(); err != nil {
		return err
	}
	cfg, err := json.Marshal(j.Config)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if j.CreatedAt.IsZero() {
		j.CreatedAt = now
	}
	if j.Version == 0 {
		j.Version = 1
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO jobs (id, project_id, name, source_connection_id, destination_connection_id,
			config_json, version, created_at, updated_at, created_by)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,$9)`,
		j.ID, j.ProjectID, j.Name, j.SourceConnectionID, j.DestinationConnectionID, cfg, j.Version, j.CreatedAt, j.CreatedBy)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	return nil
}

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	var cfg []byte
	var createdBy *string
	if err := row.Scan(&j.ID, &j.ProjectID, &j.Name, &j.SourceConnectionID, &j.DestinationConnectionID,
		&cfg, &j.Version, &j.CreatedAt, &j.UpdatedAt, &createdBy); err != nil {
		return jobs.Job{}, err
	}
	if createdBy != nil {
		j.CreatedBy = *createdBy
	}
	if err := json.Unmarshal(cfg, &j.Config); err != nil {
		return jobs.Job{}, fmt.Errorf("scan job config: %w", err)
	}
	return j, nil
}

const jobCols = `id, project_id, name, source_connection_id, destination_connection_id, config_json, version, created_at, updated_at, created_by`

// GetJob returns a job by id.
func (s *Store) GetJob(ctx context.Context, id string) (jobs.Job, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id=$1`, id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, connectors.ErrNotFound
	}
	return j, err
}

// GetJobByName returns a job by project + name.
func (s *Store) GetJobByName(ctx context.Context, projectID, name string) (jobs.Job, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE project_id=$1 AND name=$2`, projectID, name)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, connectors.ErrNotFound
	}
	return j, err
}

// ListJobs lists jobs for a project.
func (s *Store) ListJobs(ctx context.Context, filter jobs.JobFilter) ([]jobs.Job, error) {
	query := `SELECT ` + jobCols + ` FROM jobs WHERE 1=1`
	var args []any
	if filter.ProjectID != "" {
		args = append(args, filter.ProjectID)
		query += fmt.Sprintf(" AND project_id=$%d", len(args))
	}
	if filter.Name != "" {
		args = append(args, filter.Name)
		query += fmt.Sprintf(" AND name=$%d", len(args))
	}
	query += " ORDER BY name"
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []jobs.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// UpdateJob replaces mutable fields with optimistic version check.
func (s *Store) UpdateJob(ctx context.Context, j jobs.Job, expectedVersion int) error {
	if err := j.Config.Validate(); err != nil {
		return err
	}
	cfg, _ := json.Marshal(j.Config)
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET name=$2, source_connection_id=$3, destination_connection_id=$4,
			config_json=$5, version=version+1, updated_at=now()
		WHERE id=$1 AND version=$6`,
		j.ID, j.Name, j.SourceConnectionID, j.DestinationConnectionID, cfg, expectedVersion)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return connectors.ErrVersionConflict
	}
	return nil
}

// JobRepo adapts Store to jobs.Repository.
type JobRepo struct{ s *Store }

// Jobs returns a jobs.Repository view.
func (s *Store) Jobs() jobs.Repository { return JobRepo{s} }

func (r JobRepo) Create(ctx context.Context, job jobs.Job) error       { return r.s.CreateJob(ctx, job) }
func (r JobRepo) Get(ctx context.Context, id string) (jobs.Job, error) { return r.s.GetJob(ctx, id) }
func (r JobRepo) GetByName(ctx context.Context, projectID, name string) (jobs.Job, error) {
	return r.s.GetJobByName(ctx, projectID, name)
}
func (r JobRepo) List(ctx context.Context, filter jobs.JobFilter) ([]jobs.Job, error) {
	return r.s.ListJobs(ctx, filter)
}
func (r JobRepo) Update(ctx context.Context, job jobs.Job, expectedVersion int) error {
	return r.s.UpdateJob(ctx, job, expectedVersion)
}

// --- Audit ---------------------------------------------------------------------

// AppendAudit appends an audit event with scrubbed metadata.
func (s *Store) AppendAudit(ctx context.Context, e jobs.AuditEvent) error {
	meta, _ := json.Marshal(observability.Scrub(e.Metadata))
	if meta == nil {
		meta = []byte("{}")
	}
	occurred := e.OccurredAt
	if occurred.IsZero() {
		occurred = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO audit_events (actor, action, resource_type, resource_id, project_id, metadata_json, occurred_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		e.Actor, e.Action, e.ResourceType, e.ResourceID, nullIfEmpty(e.ProjectID), meta, occurred)
	return err
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// ListAudit lists audit events for a resource.
func (s *Store) ListAudit(ctx context.Context, resourceType, resourceID string, limit int) ([]jobs.AuditEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, actor, action, resource_type, resource_id, COALESCE(project_id,''), metadata_json, occurred_at
		FROM audit_events WHERE resource_type=$1 AND resource_id=$2 ORDER BY id DESC LIMIT $3`,
		resourceType, resourceID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []jobs.AuditEvent
	for rows.Next() {
		var e jobs.AuditEvent
		var meta []byte
		if err := rows.Scan(&e.ID, &e.Actor, &e.Action, &e.ResourceType, &e.ResourceID, &e.ProjectID, &meta, &e.OccurredAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(meta, &e.Metadata)
		out = append(out, e)
	}
	return out, rows.Err()
}

// _ keeps scrubbedTrunc referenced.
var _ = scrubbedTrunc

// --- AuditRepository adapter -----------------------------------------------------

// Append appends an audit event (jobs.AuditRepository).
func (s *Store) Append(ctx context.Context, event jobs.AuditEvent) error {
	return s.AppendAudit(ctx, event)
}

// List lists audit events for a resource (jobs.AuditRepository).
func (s *Store) List(ctx context.Context, resourceType, resourceID string, limit int) ([]jobs.AuditEvent, error) {
	return s.ListAudit(ctx, resourceType, resourceID, limit)
}
