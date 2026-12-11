// Package checkpoint implements durable, monotonic, versioned progress
// tracking. PostgreSQL backs production; Memory backs tests and local runs.
package checkpoint

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HalxDocs/reflow/internal/connectors"
)

// KeyType aliases connectors.KeyType for convenience.
type KeyType = connectors.KeyType

const (
	KeyTypeInteger = connectors.KeyTypeInteger
	KeyTypeText    = connectors.KeyTypeText
)

// Checkpoint aliases connectors.Checkpoint.
type Checkpoint = connectors.Checkpoint

// CheckpointKey aliases connectors.CheckpointKey.
type CheckpointKey = connectors.CheckpointKey

// Store aliases connectors.CheckpointStore.
type Store = connectors.CheckpointStore

// Status values re-exported for callers.
const (
	StatusPending             = connectors.CheckpointPending
	StatusRunning             = connectors.CheckpointRunning
	StatusCommitted           = connectors.CheckpointCommitted
	StatusFailed              = connectors.CheckpointFailed
	StatusNeedsReconciliation = connectors.CheckpointNeedsReconciliation
)

var (
	ErrVersionConflict     = connectors.ErrVersionConflict
	ErrCheckpointBackwards = connectors.ErrCheckpointBackwards
	ErrNotFound            = connectors.ErrNotFound
)

// CompareKeys compares two checkpoint keys in the ordering used by the source.
// It returns -1, 0, +1 or an error for malformed integer keys.
func CompareKeys(a, b string, kt KeyType) (int, error) {
	switch kt {
	case KeyTypeInteger:
		ai, err := strconv.ParseInt(strings.TrimSpace(a), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("compare integer key %q: %w", a, err)
		}
		bi, err := strconv.ParseInt(strings.TrimSpace(b), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("compare integer key %q: %w", b, err)
		}
		switch {
		case ai < bi:
			return -1, nil
		case ai > bi:
			return +1, nil
		default:
			return 0, nil
		}
	case KeyTypeText:
		return strings.Compare(a, b), nil
	default:
		return 0, fmt.Errorf("unknown key type %q", kt)
	}
}

// CheckAdvance verifies version + monotonicity for advancing cur to next.
// cur.Version is the currently stored version; next.Version must equal it.
func CheckAdvance(cur Checkpoint, next Checkpoint, keyType KeyType) error {
	if cur.Version != next.Version {
		return fmt.Errorf("%w: stored version %d, attempted base %d", ErrVersionConflict, cur.Version, next.Version)
	}
	if next.LastCommittedKey == nil {
		if cur.LastCommittedKey != nil {
			return fmt.Errorf("%w: cannot clear last_committed_key", ErrCheckpointBackwards)
		}
		return nil
	}
	if cur.LastCommittedKey != nil {
		cmp, err := CompareKeys(*next.LastCommittedKey, *cur.LastCommittedKey, keyType)
		if err != nil {
			return err
		}
		if cmp < 0 {
			return fmt.Errorf("%w: %q < committed %q", ErrCheckpointBackwards, *next.LastCommittedKey, *cur.LastCommittedKey)
		}
		if cmp == 0 {
			// Replaying the same key with a new batch id for an already
			// committed key is a no-op retry; allow only identical target.
			return nil
		}
	}
	return nil
}

func checkpointID(key CheckpointKey) string {
	return key.JobID + "\x00" + key.RunID + "\x00" + key.PartitionID
}

// Memory is an in-memory checkpoint store safe for concurrent use.
type Memory struct {
	mu   sync.Mutex
	data map[string]Checkpoint
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{data: make(map[string]Checkpoint)}
}

// Load returns the checkpoint for key, or a fresh pending checkpoint at
// version 0 when none exists.
func (m *Memory) Load(_ context.Context, key CheckpointKey) (Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cp, ok := m.data[checkpointID(key)]; ok {
		return cp, nil
	}
	return Checkpoint{
		JobID:       key.JobID,
		RunID:       key.RunID,
		PartitionID: key.PartitionID,
		Version:     0,
		Status:      StatusPending,
	}, nil
}

// Advance applies next. next.Version must equal the currently stored version.
func (m *Memory) Advance(_ context.Context, key CheckpointKey, next Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := checkpointID(key)
	cur, ok := m.data[id]
	if !ok {
		cur = Checkpoint{
			JobID:       key.JobID,
			RunID:       key.RunID,
			PartitionID: key.PartitionID,
			Version:     0,
			Status:      StatusPending,
		}
	}
	if err := CheckAdvance(cur, next, key.KeyType); err != nil {
		return err
	}
	updated := next
	updated.JobID = key.JobID
	updated.RunID = key.RunID
	updated.PartitionID = key.PartitionID
	updated.Version = cur.Version + 1
	updated.Status = StatusCommitted
	updated.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	m.data[id] = updated
	return nil
}

// Compile-time check.
var _ Store = (*Memory)(nil)
