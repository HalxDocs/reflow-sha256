package temporal

import (
	"context"
	"errors"
	"sync"

	"github.com/HalxDocs/reflow/internal/runs"
)

// fakeRunsRepo is a minimal in-memory runs.Repository for workflow tests. It
// mirrors the durable store's important semantics for reconciliation: batch
// rows are inserted once and updated in place, and ListBatches can be made to
// fail to exercise the "cannot verify destination" path.
type fakeRunsRepo struct {
	mu      sync.Mutex
	runs    map[string]runs.Run
	batches map[string]runs.BatchRecord
	events  []runs.RunEvent

	listErr error
}

func newFakeRunsRepo() *fakeRunsRepo {
	return &fakeRunsRepo{
		runs:    map[string]runs.Run{},
		batches: map[string]runs.BatchRecord{},
	}
}

func (f *fakeRunsRepo) CreateRun(_ context.Context, r runs.Run) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[r.ID] = r
	return nil
}

func (f *fakeRunsRepo) GetRun(_ context.Context, id string) (runs.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[id]
	if !ok {
		// Workflow tests do not always seed a run row; a zero-value run is
		// enough for progress aggregation.
		return runs.Run{ID: id}, nil
	}
	return r, nil
}

func (f *fakeRunsRepo) ListRuns(_ context.Context, _ string, _ int) ([]runs.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]runs.Run, 0, len(f.runs))
	for _, r := range f.runs {
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeRunsRepo) UpdateRunStatus(_ context.Context, id string, u runs.RunUpdate) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runs[id]
	r.ID = id
	if u.Status != nil {
		r.Status = *u.Status
	}
	if u.StartedAt != nil {
		r.StartedAt = u.StartedAt
	}
	if u.FinishedAt != nil {
		r.FinishedAt = u.FinishedAt
	}
	if u.SourceCount != nil {
		r.SourceCount = *u.SourceCount
	}
	if u.DestinationCount != nil {
		r.DestinationCount = *u.DestinationCount
	}
	if u.BatchesCompleted != nil {
		r.BatchesCompleted = *u.BatchesCompleted
	}
	if u.BatchesFailed != nil {
		r.BatchesFailed = *u.BatchesFailed
	}
	if u.CheckpointPosition != nil {
		r.CheckpointPosition = *u.CheckpointPosition
	}
	if u.ErrorCode != nil {
		r.ErrorCode = *u.ErrorCode
	}
	if u.ErrorMessage != nil {
		r.ErrorMessage = *u.ErrorMessage
	}
	f.runs[id] = r
	return nil
}

func (f *fakeRunsRepo) InsertBatch(_ context.Context, b runs.BatchRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.batches[b.ID]; ok {
		return nil // ON CONFLICT (id) DO NOTHING
	}
	f.batches[b.ID] = b
	return nil
}

func (f *fakeRunsRepo) UpdateBatch(_ context.Context, b runs.BatchRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.batches[b.ID]; !ok {
		f.batches[b.ID] = b
		return nil
	}
	f.batches[b.ID] = b
	return nil
}

func (f *fakeRunsRepo) ListBatches(_ context.Context, _ string, _ int) ([]runs.BatchRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make([]runs.BatchRecord, 0, len(f.batches))
	for _, b := range f.batches {
		out = append(out, b)
	}
	return out, nil
}

func (f *fakeRunsRepo) AppendRunEvent(_ context.Context, runID, eventType string, payload map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, runs.RunEvent{RunID: runID, EventType: eventType, Payload: payload})
	return nil
}

func (f *fakeRunsRepo) ListRunEvents(_ context.Context, _ string, _ int) ([]runs.RunEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]runs.RunEvent, len(f.events))
	copy(out, f.events)
	return out, nil
}

var errListBatches = errors.New("injected batch listing failure")
