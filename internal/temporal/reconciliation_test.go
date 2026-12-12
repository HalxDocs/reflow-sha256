package temporal

import (
	"context"
	"testing"

	"go.temporal.io/sdk/testsuite"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	memoryconn "github.com/HalxDocs/reflow/internal/connectors/memory"
)

// reconcileStub lets a test override only Reconcile while keeping the real
// write path, so we can simulate a destination whose truth cannot be verified.
type reconcileStub struct {
	connectors.Destination
	fn func(ctx context.Context, batchID string) (connectors.ReconcileResult, error)
}

func (s *reconcileStub) Reconcile(ctx context.Context, batchID string) (connectors.ReconcileResult, error) {
	return s.fn(ctx, batchID)
}

func activitiesFor(records []connectors.Record, dst connectors.Destination, repo *fakeRunsRepo) *Activities {
	a := &Activities{Checkpoints: checkpoint.NewMemory(), Runs: repo}
	a.NewSource = func(_ context.Context, _ ConnectionSnapshot, _ connectors.ReadSpec) (connectors.Source, error) {
		return memoryconn.NewSource(records, "id", connectors.KeyTypeInteger), nil
	}
	a.NewDestination = func(_ context.Context, _ ConnectionSnapshot, _ connectors.WriteSpec) (connectors.Destination, error) {
		return dst, nil
	}
	return a
}

func recordsN(n int) []connectors.Record {
	recs := make([]connectors.Record, 0, n)
	for i := 1; i <= n; i++ {
		recs = append(recs, connectors.Record{"id": int64(i)})
	}
	return recs
}

func runBackfill(t *testing.T, a *Activities, runID string, batchSize int) BackfillResult {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	registerWorkflowActivities(env, a)
	env.ExecuteWorkflow(BackfillWorkflowName, workflowInput(runID, batchSize))
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result BackfillResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("get result: %v", err)
	}
	return result
}

// A destination that cannot confirm the batch (unknown outcome) must never be
// reported as completed, even though every write succeeded locally.
func TestFinalReconciliationUnknownOutcomeIsNotCompleted(t *testing.T) {
	base := memoryconn.NewDestination("merge_upsert", []string{"id"})
	dst := &reconcileStub{
		Destination: base,
		fn: func(_ context.Context, batchID string) (connectors.ReconcileResult, error) {
			return connectors.ReconcileResult{BatchID: batchID, Committed: false, Status: "unknown"}, nil
		},
	}
	repo := newFakeRunsRepo()
	result := runBackfill(t, activitiesFor(recordsN(25), dst, repo), "run-unverified", 10)

	if !result.NeedsReconciliation {
		t.Fatalf("expected NeedsReconciliation, got status %q", result.Status)
	}
	if result.Status != "needs-reconciliation" {
		t.Fatalf("status = %q, want needs-reconciliation", result.Status)
	}
	if result.ErrorCode != "reconciliation_unverified" {
		t.Fatalf("error code = %q", result.ErrorCode)
	}
}

// If we cannot even enumerate the batches we believe we committed, we cannot
// verify destination truth and must not claim completion.
func TestFinalReconciliationListFailureIsNotCompleted(t *testing.T) {
	dest := memoryconn.NewDestination("merge_upsert", []string{"id"})
	repo := newFakeRunsRepo()
	repo.listErr = errListBatches
	a := activitiesFor(recordsN(25), dest, repo)
	result := runBackfill(t, a, "run-list-failure", 10)

	if result.Status != "needs-reconciliation" || !result.NeedsReconciliation {
		t.Fatalf("status = %q needs=%v, want needs-reconciliation", result.Status, result.NeedsReconciliation)
	}
}

// A reconciliation result whose row count disagrees with the recorded write is
// a discrepancy, not a success.
func TestFinalReconciliationCountMismatchIsNotCompleted(t *testing.T) {
	base := memoryconn.NewDestination("merge_upsert", []string{"id"})
	dst := &reconcileStub{
		Destination: base,
		fn: func(_ context.Context, batchID string) (connectors.ReconcileResult, error) {
			return connectors.ReconcileResult{
				BatchID: batchID, Committed: true, Status: "committed", DestinationCount: 999,
			}, nil
		},
	}
	result := runBackfill(t, activitiesFor(recordsN(25), dst, newFakeRunsRepo()), "run-count-mismatch", 10)

	if result.Status != "needs-reconciliation" || !result.NeedsReconciliation {
		t.Fatalf("status = %q needs=%v, want needs-reconciliation", result.Status, result.NeedsReconciliation)
	}
}

// The positive case: destination confirms every batch and the counts agree, so
// the run is completed.
func TestFinalReconciliationVerifiedCompletes(t *testing.T) {
	dest := memoryconn.NewDestination("merge_upsert", []string{"id"})
	result := runBackfill(t, activitiesFor(recordsN(25), dest, newFakeRunsRepo()), "run-verified", 10)

	if result.Status != "completed" || result.NeedsReconciliation {
		t.Fatalf("status = %q needs=%v, want completed", result.Status, result.NeedsReconciliation)
	}
}
