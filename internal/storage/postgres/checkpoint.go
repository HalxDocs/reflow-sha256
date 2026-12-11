package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
)

// CheckpointStore implements checkpoint.Store on PostgreSQL.
type CheckpointStore struct {
	pool *pgxpool.Pool
}

// NewCheckpointStore returns a Postgres checkpoint store.
func NewCheckpointStore(pool *pgxpool.Pool) *CheckpointStore { return &CheckpointStore{pool: pool} }

// Load returns checkpoint for key, or fresh pending checkpoint at version 0.
func (s *CheckpointStore) Load(ctx context.Context, key checkpoint.CheckpointKey) (checkpoint.Checkpoint, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT job_id, run_id, partition_id, last_committed_key, batch_id, version, status, updated_at
		FROM checkpoints WHERE run_id=$1 AND partition_id=$2`, key.RunID, key.PartitionID)
	cp, err := scanCheckpoint(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return checkpoint.Checkpoint{
			JobID:       key.JobID,
			RunID:       key.RunID,
			PartitionID: key.PartitionID,
			Version:     0,
			Status:      checkpoint.StatusPending,
		}, nil
	}
	if err != nil {
		return checkpoint.Checkpoint{}, err
	}
	return cp, nil
}

func scanCheckpoint(row pgx.Row) (checkpoint.Checkpoint, error) {
	var cp checkpoint.Checkpoint
	var lastKey *string
	var batchID *string
	var updatedAt time.Time
	if err := row.Scan(&cp.JobID, &cp.RunID, &cp.PartitionID, &lastKey, &batchID, &cp.Version, &cp.Status, &updatedAt); err != nil {
		return checkpoint.Checkpoint{}, err
	}
	cp.LastCommittedKey = lastKey
	cp.BatchID = batchID
	cp.UpdatedAt = updatedAt.UTC().Format(time.RFC3339Nano)
	return cp, nil
}

// Advance applies next after a confirmed destination outcome. The transaction
// re-checks version + monotonicity under SELECT FOR UPDATE; progress never
// moves backwards; version conflicts are rejected.
func (s *CheckpointStore) Advance(ctx context.Context, key checkpoint.CheckpointKey, next checkpoint.Checkpoint) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("checkpoint advance: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var cur checkpoint.Checkpoint
	found := true
	row := tx.QueryRow(ctx, `
		SELECT job_id, run_id, partition_id, last_committed_key, batch_id, version, status, updated_at
		FROM checkpoints WHERE run_id=$1 AND partition_id=$2 FOR UPDATE`, key.RunID, key.PartitionID)
	cur, err = scanCheckpoint(row)
	if errors.Is(err, pgx.ErrNoRows) {
		found = false
		cur = checkpoint.Checkpoint{
			JobID:       key.JobID,
			RunID:       key.RunID,
			PartitionID: key.PartitionID,
			Version:     0,
			Status:      checkpoint.StatusPending,
		}
	} else if err != nil {
		return fmt.Errorf("checkpoint advance: read current: %w", err)
	}

	if err := checkpoint.CheckAdvance(cur, next, key.KeyType); err != nil {
		return err
	}

	newVersion := cur.Version + 1
	status := next.Status
	if status == "" {
		status = checkpoint.StatusCommitted
	}
	jobID := key.JobID
	if jobID == "" {
		jobID = cur.JobID
	}

	if !found {
		_, err = tx.Exec(ctx, `
			INSERT INTO checkpoints (run_id, partition_id, job_id, last_committed_key, batch_id, version, status, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			key.RunID, key.PartitionID, jobID, next.LastCommittedKey, next.BatchID, newVersion, status, time.Now().UTC())
	} else {
		var res pgconn.CommandTag
		res, err = tx.Exec(ctx, `
			UPDATE checkpoints SET last_committed_key=$3, batch_id=$4, version=$5, status=$6, updated_at=$7
			WHERE run_id=$1 AND partition_id=$2 AND version=$8`,
			key.RunID, key.PartitionID, next.LastCommittedKey, next.BatchID, newVersion, status, time.Now().UTC(), cur.Version)
		if err == nil && res.RowsAffected() == 0 {
			err = connectors.ErrVersionConflict
		}
	}
	if err != nil {
		return fmt.Errorf("checkpoint advance: write: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("checkpoint advance: commit: %w", err)
	}
	return nil
}

// Compile-time check.
var _ checkpoint.Store = (*CheckpointStore)(nil)
