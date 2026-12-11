package temporal

import (
	"context"
	"fmt"
	"testing"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	memoryconn "github.com/HalxDocs/reflow/internal/connectors/memory"
	"github.com/HalxDocs/reflow/internal/engine"
	"github.com/HalxDocs/reflow/internal/jobs"
)

func intRecords(n int) []connectors.Record {
	var recs []connectors.Record
	for i := 1; i <= n; i++ {
		recs = append(recs, connectors.Record{"id": int64(i), "name": fmt.Sprintf("rec-%d", i)})
	}
	return recs
}

func recoveryInput(runID string, batchSize int) BatchInput {
	cfg := jobs.DefaultJobConfig()
	cfg.BatchSize = batchSize
	cfg.Source.Table = "customers"
	cfg.Source.KeyColumn = "id"
	cfg.Source.KeyType = connectors.KeyTypeInteger
	cfg.WriteSemantics = jobs.WriteSemanticsMergeUpsert
	cfg.Destination.Table = "customers"
	cfg.Destination.MergeKeys = []string{"id"}
	return BatchInput{
		RunID:          runID,
		JobID:          "job-1",
		ProjectID:      "default",
		PartitionID:    PartitionDefault,
		ConfigSnapshot: cfg,
		BatchSize:      batchSize,
	}
}

func recoveryActivities(records []connectors.Record, dest *memoryconn.Destination, ck checkpoint.Store, runID string) *Activities {
	a := &Activities{Checkpoints: ck}
	a.NewSource = func(_ context.Context, _ ConnectionSnapshot, _ connectors.ReadSpec) (connectors.Source, error) {
		return memoryconn.NewSource(records, "id", connectors.KeyTypeInteger), nil
	}
	a.NewDestination = func(_ context.Context, _ ConnectionSnapshot, _ connectors.WriteSpec) (connectors.Destination, error) {
		return dest, nil
	}
	return a
}

// TestCriticalUncertaintyNoDuplicateLogicalData is Reflow's release gate:
// simulate a destination write that succeeds while the worker loses the
// response; prove retry creates no duplicate logical data; prove truthful
// final status + checkpoint advancement.
func TestCriticalUncertaintyNoDuplicateLogicalData(t *testing.T) {
	const n = 1000
	const batchSize = 100
	runID := "run-uncertainty"
	records := intRecords(n)

	dest := memoryconn.NewDestination(jobs.WriteSemanticsMergeUpsert, []string{"id"})
	ck := checkpoint.NewMemory()

	// ---- Phase 1: process killed after destination commit, before checkpoint + response. ----
	ctx := context.Background()
	firstSrc := memoryconn.NewSource(records, "id", connectors.KeyTypeInteger)
	page, err := firstSrc.ReadBatch(ctx, engine.CursorStart(), batchSize)
	if err != nil {
		t.Fatal(err)
	}
	endKey := page.NextCursor.Key
	firstBatchID := engine.DeriveBatchID(runID, PartitionDefault, "", false, endKey)
	firstBatch := page
	firstBatch.ID = firstBatchID
	firstBatch.RunID = runID
	firstBatch.PartitionID = PartitionDefault
	firstBatch.SourceCount = len(page.Records)

	dest.FailAfterCommitOnce[firstBatchID] = true
	if _, err := dest.WriteBatch(ctx, firstBatch, firstBatchID); err == nil {
		t.Fatal("expected injected lost-response error")
	}
	// Destination DID commit. Checkpoint did NOT advance (kill before step 6).
	if cur, _ := ck.Load(ctx, checkpoint.CheckpointKey{JobID: "job-1", RunID: runID, PartitionID: PartitionDefault, KeyType: checkpoint.KeyTypeInteger}); cur.LastCommittedKey != nil {
		t.Fatalf("checkpoint advanced without confirmed response: %+v", cur)
	}
	recon, _ := dest.Reconcile(ctx, firstBatchID)
	if !recon.Committed {
		t.Fatal("premise failed: destination didn't commit")
	}

	// ---- Phase 2: restart; run to completion from durable checkpoint. ----
	a := recoveryActivities(records, dest, ck, runID)
	in := recoveryInput(runID, batchSize)

	var totalCommitted int
	for i := 0; i < 100; i++ {
		res, err := a.ReadTransformWrite(ctx, in)
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if res.Skipped {
			break
		}
		totalCommitted++
	}
	if totalCommitted != n/batchSize {
		t.Fatalf("expected %d committed batches incl. replayed first, got %d", n/batchSize, totalCommitted)
	}

	if got := dest.UniqueLogicalCount(); got != n {
		t.Fatalf("duplicate or missing logical data: unique=%d want=%d (appended=%d)", got, n, dest.AppendedCount())
	}

	final, err := ck.Load(ctx, checkpoint.CheckpointKey{JobID: "job-1", RunID: runID, PartitionID: PartitionDefault, KeyType: checkpoint.KeyTypeInteger})
	if err != nil {
		t.Fatal(err)
	}
	if final.LastCommittedKey == nil || *final.LastCommittedKey != fmt.Sprint(n) {
		t.Fatalf("final checkpoint %v want %d", final.LastCommittedKey, n)
	}
	if final.Version != n/batchSize {
		t.Fatalf("checkpoint version %d want %d", final.Version, n/batchSize)
	}

	// ---- Phase 3: full replay protection: re-running from scratch checkpoint
	// while destination retains committed batches creates no duplicates. ----
	replayDestCount := dest.UniqueLogicalCount()
	if _, err := dest.WriteBatch(ctx, firstBatch, firstBatchID); err != nil {
		t.Fatal(err)
	} // direct retry
	if dest.UniqueLogicalCount() != replayDestCount {
		t.Fatal("retry created duplicate")
	}
}

func TestCriticalUncertaintyAppendMode(t *testing.T) {
	const n = 500
	const batchSize = 50
	runID := "run-uncertainty-append"
	records := intRecords(n)

	dest := memoryconn.NewDestination(jobs.WriteSemanticsAppend, nil)
	ck := checkpoint.NewMemory()

	ctx := context.Background()
	firstSrc := memoryconn.NewSource(records, "id", connectors.KeyTypeInteger)
	page, _ := firstSrc.ReadBatch(ctx, engine.CursorStart(), batchSize)
	endKey := page.NextCursor.Key
	batchID := engine.DeriveBatchID(runID, PartitionDefault, "", false, endKey)
	b := page
	b.ID = batchID
	b.RunID = runID
	b.PartitionID = PartitionDefault
	b.SourceCount = len(page.Records)

	dest.FailAfterCommitOnce[batchID] = true
	_, _ = dest.WriteBatch(ctx, b, batchID) // committed; response lost

	a := recoveryActivities(records, dest, ck, runID)
	in := recoveryInput(runID, batchSize)
	in.ConfigSnapshot.WriteSemantics = jobs.WriteSemanticsAppend
	in.ConfigSnapshot.Destination.MergeKeys = nil

	for i := 0; i < 100; i++ {
		res, err := a.ReadTransformWrite(ctx, in)
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if res.Skipped {
			break
		}
	}
	if got := dest.UniqueLogicalCount(); got != n {
		t.Fatalf("append mode duplicates: appended=%d want=%d", got, n)
	}
}

func TestCheckpointAdvancesOnlyAfterConfirmedDestination(t *testing.T) {
	dest := memoryconn.NewDestination(jobs.WriteSemanticsAppend, nil)
	dest.FailBeforeCommitOnce = make(map[string]bool)
	ck := checkpoint.NewMemory()
	records := intRecords(10)
	a := recoveryActivities(records, dest, ck, "run-order")
	in := recoveryInput("run-order", 5)

	// Inject a retryable failure before commit for the first batch ID.
	firstSrc := memoryconn.NewSource(records, "id", connectors.KeyTypeInteger)
	page, _ := firstSrc.ReadBatch(context.Background(), engine.CursorStart(), 5)
	endKey := page.NextCursor.Key
	batchID := engine.DeriveBatchID("run-order", PartitionDefault, "", false, endKey)
	dest.FailBeforeCommitOnce[batchID] = true

	_, err := a.ReadTransformWrite(context.Background(), in)
	if err == nil {
		t.Fatal("expected failure before commit")
	}
	cur, _ := ck.Load(context.Background(), checkpoint.CheckpointKey{JobID: "job-1", RunID: "run-order", PartitionID: PartitionDefault, KeyType: checkpoint.KeyTypeInteger})
	if cur.LastCommittedKey != nil {
		t.Fatalf("checkpoint advanced without confirmed destination: %+v", cur)
	}

	// Retry succeeds (injected fault was one-shot); checkpoint advances.
	if _, err := a.ReadTransformWrite(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	cur, _ = ck.Load(context.Background(), checkpoint.CheckpointKey{JobID: "job-1", RunID: "run-order", PartitionID: PartitionDefault, KeyType: checkpoint.KeyTypeInteger})
	if cur.LastCommittedKey == nil {
		t.Fatal("checkpoint not advanced after confirmed write")
	}
}
