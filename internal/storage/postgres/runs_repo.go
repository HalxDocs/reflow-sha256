package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/runs"
)

const runCols = `id, job_id, project_id, config_snapshot, connection_snapshot, status,
	temporal_workflow_id, temporal_run_id, started_at, finished_at, created_at, created_by,
	source_count, destination_count, batches_completed, batches_failed, checkpoint_position,
	error_code, error_message`

func scanRun(row pgx.Row) (runs.Run, error) {
	var r runs.Run
	var cfg []byte
	var connSnap []byte
	var temporalRunID *string
	var createdBy *string
	var checkpointPosition *string
	var errCode, errMsg *string
	var status string
	if err := row.Scan(&r.ID, &r.JobID, &r.ProjectID, &cfg, &connSnap, &status,
		&r.TemporalWorkflowID, &temporalRunID, &r.StartedAt, &r.FinishedAt, &r.CreatedAt, &createdBy,
		&r.SourceCount, &r.DestinationCount, &r.BatchesCompleted, &r.BatchesFailed, &checkpointPosition,
		&errCode, &errMsg); err != nil {
		return runs.Run{}, err
	}
	r.Status = runs.Status(status)
	if temporalRunID != nil {
		r.TemporalRunID = *temporalRunID
	}
	if createdBy != nil {
		r.CreatedBy = *createdBy
	}
	if checkpointPosition != nil {
		r.CheckpointPosition = *checkpointPosition
	}
	if errCode != nil {
		r.ErrorCode = *errCode
	}
	if errMsg != nil {
		r.ErrorMessage = *errMsg
	}
	if err := json.Unmarshal(cfg, &r.ConfigSnapshot); err != nil {
		return runs.Run{}, fmt.Errorf("scan run config_snapshot: %w", err)
	}
	var conns struct {
		Source      runs.ConnectionSnapshot `json:"source"`
		Destination runs.ConnectionSnapshot `json:"destination"`
	}
	_ = json.Unmarshal(connSnap, &conns)
	r.SourceConnection = conns.Source
	r.DestinationConnection = conns.Destination
	return r, nil
}

// CreateRun inserts a run in 'created' status.
func (s *Store) CreateRun(ctx context.Context, run runs.Run) error {
	cfg, err := json.Marshal(run.ConfigSnapshot)
	if err != nil {
		return err
	}
	connSnap, err := json.Marshal(map[string]any{
		"source":      run.SourceConnection,
		"destination": run.DestinationConnection,
	})
	if err != nil {
		return err
	}
	created := run.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}
	status := run.Status
	if status == "" {
		status = runs.StatusCreated
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO runs (id, job_id, project_id, config_snapshot, connection_snapshot, status,
			temporal_workflow_id, created_at, created_by)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		run.ID, run.JobID, run.ProjectID, cfg, connSnap, status, run.TemporalWorkflowID, created, nullIfEmpty(run.CreatedBy))
	if err != nil {
		return fmt.Errorf("create run: %w", err)
	}
	return nil
}

// GetRun returns a run by id.
func (s *Store) GetRun(ctx context.Context, id string) (runs.Run, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+runCols+` FROM runs WHERE id=$1`, id)
	r, err := scanRun(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return runs.Run{}, connectors.ErrNotFound
	}
	return r, err
}

// ListRuns lists runs for a job (or project-wide when jobID empty).
func (s *Store) ListRuns(ctx context.Context, jobID string, limit int) ([]runs.Run, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `SELECT ` + runCols + ` FROM runs`
	var args []any
	if jobID != "" {
		args = append(args, jobID)
		query += " WHERE job_id=$1"
	}
	args = append(args, limit)
	query += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d", len(args))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []runs.Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpdateRunStatus applies a partial update.
func (s *Store) UpdateRunStatus(ctx context.Context, id string, u runs.RunUpdate) error {
	var sets []string
	var args []any

	add := func(col string, v any) {
		args = append(args, v)
		sets = append(sets, fmt.Sprintf("%s=$%d", col, len(args)))
	}

	if u.Status != nil {
		add("status", string(*u.Status))
	}
	if u.StartedAt != nil {
		add("started_at", *u.StartedAt)
	}
	if u.FinishedAt != nil {
		add("finished_at", *u.FinishedAt)
	}
	if u.TemporalRunID != nil {
		add("temporal_run_id", *u.TemporalRunID)
	}
	if u.ErrorCode != nil {
		add("error_code", scrubbedTrunc(*u.ErrorCode, 128))
	}
	if u.ErrorMessage != nil {
		add("error_message", scrubbedTrunc(*u.ErrorMessage, 4096))
	}
	if u.SourceCount != nil {
		add("source_count", *u.SourceCount)
	}
	if u.DestinationCount != nil {
		add("destination_count", *u.DestinationCount)
	}
	if u.BatchesCompleted != nil {
		add("batches_completed", *u.BatchesCompleted)
	}
	if u.BatchesFailed != nil {
		add("batches_failed", *u.BatchesFailed)
	}
	if u.CheckpointPosition != nil {
		add("checkpoint_position", *u.CheckpointPosition)
	}
	if len(sets) == 0 {
		return nil
	}
	args = append(args, id)
	query := fmt.Sprintf("UPDATE runs SET %s WHERE id=$%d", joinComma(sets), len(args))
	tag, err := s.pool.Exec(ctx, query, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return connectors.ErrNotFound
	}
	return nil
}

func joinComma(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ", "
		}
		out += p
	}
	return out
}

// InsertBatch records a batch attempt. Retried attempts reuse the
// deterministic batch ID; identity fields (run, partition, batch key) are never
// rewritten.
func (s *Store) InsertBatch(ctx context.Context, b runs.BatchRecord) error {
	started := b.StartedAt
	finished := b.FinishedAt
	errMsg := ""
	if b.ErrorMessage != "" {
		errMsg = scrubbedTrunc(b.ErrorMessage, 4096)
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO batches (id, run_id, partition_id, batch_key, status, attempts,
			source_count, destination_count, error_code, error_message, load_id, query_id, started_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		ON CONFLICT (id) DO NOTHING`,
		b.ID, b.RunID, partitionOrDefault(b.PartitionID), b.BatchKey, string(b.Status), b.Attempts,
		b.SourceCount, b.DestinationCount, nullIfEmpty(b.ErrorCode), nullIfEmpty(errMsg), nullIfEmpty(b.LoadID), nullIfEmpty(b.QueryID), started, finished)
	if err != nil {
		return fmt.Errorf("insert batch: %w", err)
	}
	return nil
}

// UpdateBatch records a batch outcome for an existing batch ID.
func (s *Store) UpdateBatch(ctx context.Context, b runs.BatchRecord) error {
	errMsg := ""
	if b.ErrorMessage != "" {
		errMsg = scrubbedTrunc(b.ErrorMessage, 4096)
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE batches SET
			status=$2, attempts=$3, source_count=$4, destination_count=$5,
			error_code=$6, error_message=$7,
			load_id=COALESCE($8, load_id), query_id=COALESCE($9, query_id),
			started_at=COALESCE(started_at, $10), finished_at=$11
		WHERE id=$1`,
		b.ID, string(b.Status), b.Attempts, b.SourceCount, b.DestinationCount,
		nullIfEmpty(b.ErrorCode), nullIfEmpty(errMsg), nullIfEmpty(b.LoadID), nullIfEmpty(b.QueryID), b.StartedAt, b.FinishedAt)
	if err != nil {
		return fmt.Errorf("update batch: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Batch wasn't recorded (e.g. recording lost); insert it.
		return s.InsertBatch(ctx, b)
	}
	return nil
}

func partitionOrDefault(p string) string {
	if p == "" {
		return "partition-0"
	}
	return p
}

// ListBatches lists batch records for a run.
func (s *Store) ListBatches(ctx context.Context, runID string, limit int) ([]runs.BatchRecord, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id, partition_id, batch_key, status, attempts, source_count, destination_count,
			COALESCE(error_code,''), COALESCE(error_message,''), COALESCE(load_id,''), COALESCE(query_id,''),
			started_at, finished_at
		FROM batches WHERE run_id=$1 ORDER BY started_at NULLS LAST, id LIMIT $2`, runID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []runs.BatchRecord
	for rows.Next() {
		var b runs.BatchRecord
		var status string
		if err := rows.Scan(&b.ID, &b.RunID, &b.PartitionID, &b.BatchKey, &status, &b.Attempts,
			&b.SourceCount, &b.DestinationCount, &b.ErrorCode, &b.ErrorMessage, &b.LoadID, &b.QueryID,
			&b.StartedAt, &b.FinishedAt); err != nil {
			return nil, err
		}
		b.Status = runs.BatchStatus(status)
		out = append(out, b)
	}
	return out, rows.Err()
}

// AppendRunEvent appends a scrubbed run event.
func (s *Store) AppendRunEvent(ctx context.Context, runID, eventType string, payload map[string]any) error {
	pj, _ := json.Marshal(observability.Scrub(payload))
	if pj == nil {
		pj = []byte("{}")
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO run_events (run_id, event_type, payload_json, occurred_at) VALUES ($1,$2,$3,$4)`,
		runID, eventType, pj, time.Now().UTC())
	return err
}

// ListRunEvents lists events for a run.
func (s *Store) ListRunEvents(ctx context.Context, runID string, limit int) ([]runs.RunEvent, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id, event_type, payload_json, occurred_at FROM run_events
		WHERE run_id=$1 ORDER BY id ASC LIMIT $2`, runID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []runs.RunEvent
	for rows.Next() {
		var e runs.RunEvent
		var pj []byte
		if err := rows.Scan(&e.ID, &e.RunID, &e.EventType, &pj, &e.OccurredAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(pj, &e.Payload)
		out = append(out, e)
	}
	return out, rows.Err()
}

// RunRepo returns a runs.Repository view.
func (s *Store) RunRepo() runs.Repository { return s }

// Ensure Store implements runs.Repository.
var _ runs.Repository = (*Store)(nil)
