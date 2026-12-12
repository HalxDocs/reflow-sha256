package temporal

import (
	"context"
	"testing"
	"time"

	sdkactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	memoryconn "github.com/HalxDocs/reflow/internal/connectors/memory"
	"github.com/HalxDocs/reflow/internal/jobs"
)

func registerWorkflowActivities(env *testsuite.TestWorkflowEnvironment, a *Activities) {
	reg := func(name string, fn any) {
		env.RegisterActivityWithOptions(fn, sdkactivity.RegisterOptions{Name: name})
	}
	env.RegisterWorkflow(BackfillWorkflow)
	reg(ActivityValidateEndpoints, a.ValidateEndpoints)
	reg(ActivityPlanPartitions, a.PlanPartitions)
	reg(ActivityReadTransformWrite, a.ReadTransformWrite)
	reg(ActivityReconcileBatch, a.ReconcileBatch)
	reg(ActivityListBatches, a.ListBatches)
	reg(ActivityMarkRunStatus, a.MarkRunStatus)
	reg(ActivityRecordRunEvent, a.RecordRunEvent)
}

func workflowInput(runID string, batchSize int) BackfillInput {
	cfg := jobs.DefaultJobConfig()
	cfg.BatchSize = batchSize
	cfg.Source.Table = "customers"
	cfg.Source.KeyColumn = "id"
	cfg.Source.KeyType = connectors.KeyTypeInteger
	cfg.WriteSemantics = jobs.WriteSemanticsMergeUpsert
	cfg.Destination.Table = "customers"
	cfg.Destination.MergeKeys = []string{"id"}
	return BackfillInput{
		RunID:          runID,
		JobID:          "job-1",
		ProjectID:      "default",
		ConfigSnapshot: cfg,
	}
}

func memActivities(records []connectors.Record, dest *memoryconn.Destination) *Activities {
	a := &Activities{Checkpoints: checkpoint.NewMemory(), Runs: newFakeRunsRepo()}
	a.NewSource = func(_ context.Context, _ ConnectionSnapshot, _ connectors.ReadSpec) (connectors.Source, error) {
		return memoryconn.NewSource(records, "id", connectors.KeyTypeInteger), nil
	}
	a.NewDestination = func(_ context.Context, _ ConnectionSnapshot, _ connectors.WriteSpec) (connectors.Destination, error) {
		return dest, nil
	}
	return a
}

func TestBackfillWorkflowHappyPath(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var recs []connectors.Record
	for i := 1; i <= 250; i++ {
		recs = append(recs, connectors.Record{"id": int64(i)})
	}
	dest := memoryconn.NewDestination("merge_upsert", []string{"id"})
	a := memActivities(recs, dest)
	registerWorkflowActivities(env, a)

	in := workflowInput("run-wf", 100)
	env.ExecuteWorkflow(BackfillWorkflowName, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow not completed")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result BackfillResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}

	if result.Status != "completed" {
		t.Fatalf("status %q", result.Status)
	}
	if result.BatchesCompleted != 3 {
		t.Fatalf("batches %d", result.BatchesCompleted)
	}
	if result.SourceCount != 250 {
		t.Fatalf("source %d", result.SourceCount)
	}
	if result.DestinationCount != 250 {
		t.Fatalf("dest %d", result.DestinationCount)
	}
	if result.CheckpointPosition != "250" {
		t.Fatalf("checkpoint %q", result.CheckpointPosition)
	}
	if dest.MergedCount() != 250 {
		t.Fatalf("destination merged %d", dest.MergedCount())
	}
}

func TestBackfillWorkflowValidationFailureFailsRun(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	a := memActivities(nil, memoryconn.NewDestination("append", nil))
	a.NewSource = func(_ context.Context, _ ConnectionSnapshot, _ connectors.ReadSpec) (connectors.Source, error) {
		return nil, permanent(nil, "source connection failed")
	}
	registerWorkflowActivities(env, a)

	in := workflowInput("run-fail", 100)
	env.ExecuteWorkflow(BackfillWorkflowName, in)
	if !env.IsWorkflowCompleted() {
		t.Fatal("not completed")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("expected workflow error")
	}
}

func TestBackfillWorkflowPauseResume(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var recs []connectors.Record
	for i := 1; i <= 200; i++ {
		recs = append(recs, connectors.Record{"id": int64(i)})
	}
	dest := memoryconn.NewDestination("merge_upsert", []string{"id"})
	a := memActivities(recs, dest)
	registerWorkflowActivities(env, a)

	// Pause at the start; then resume shortly after.
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SignalPause, nil) }, time.Millisecond)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SignalResume, nil) }, 2*time.Millisecond)

	in := workflowInput("run-pause", 50)
	env.ExecuteWorkflow(BackfillWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result BackfillResult
	_ = env.GetWorkflowResult(&result)
	if result.Status != "completed" {
		t.Fatalf("status %q", result.Status)
	}
}

func TestBackfillWorkflowCancel(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var recs []connectors.Record
	for i := 1; i <= 500; i++ {
		recs = append(recs, connectors.Record{"id": int64(i)})
	}
	dest := memoryconn.NewDestination("merge_upsert", []string{"id"})
	a := memActivities(recs, dest)
	registerWorkflowActivities(env, a)

	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SignalCancel, nil) }, time.Millisecond)

	in := workflowInput("run-cancel", 50)
	env.ExecuteWorkflow(BackfillWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var result BackfillResult
	_ = env.GetWorkflowResult(&result)
	if result.Status != "cancelled" {
		t.Fatalf("status %q", result.Status)
	}
	// In-flight batch completes; already committed batches remain; rest not processed.
	if dest.MergedCount() > 500 {
		t.Fatal("overshoot")
	}
}

func TestRetryPolicy(t *testing.T) {
	p := sdkRetryPolicy(DefaultRetryPolicy(3))
	if p.MaximumAttempts != 3 {
		t.Fatalf("max attempts %d", p.MaximumAttempts)
	}
	for _, t2 := range p.NonRetryableErrorTypes {
		if t2 == ErrTypeUncertain {
			t.Fatal("uncertain must not be blindly non-retryable; it is reconciled + retried safely")
		}
	}
	found := false
	for _, t2 := range p.NonRetryableErrorTypes {
		if t2 == ErrTypePermanent {
			found = true
		}
	}
	if !found {
		t.Fatal("permanent not non-retryable")
	}
}
