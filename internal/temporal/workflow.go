package temporal

import (
	"errors"
	"time"

	sdkactivity "go.temporal.io/sdk/activity"
	sdktemporal "go.temporal.io/sdk/temporal"
	sdkworker "go.temporal.io/sdk/worker"
	sdkworkflow "go.temporal.io/sdk/workflow"

	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/runs"
)

func sdkRetryPolicy(p *RetryPolicy) *sdktemporal.RetryPolicy {
	if p == nil {
		p = DefaultRetryPolicy(5)
	}
	return &sdktemporal.RetryPolicy{
		InitialInterval:        p.InitialInterval,
		BackoffCoefficient:     p.BackoffCoefficient,
		MaximumInterval:        p.MaximumInterval,
		MaximumAttempts:        int32(p.MaximumAttempts),
		NonRetryableErrorTypes: p.NonRetryableErrorTypes,
	}
}

func shortOpts(ctx sdkworkflow.Context) sdkworkflow.Context {
	return sdkworkflow.WithActivityOptions(ctx, sdkworkflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &sdktemporal.RetryPolicy{MaximumAttempts: 3, InitialInterval: time.Second, BackoffCoefficient: 2},
	})
}

func appErrType(err error, errType string) bool {
	var appErr *sdktemporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Type() == errType
	}
	// Temporal wraps activity errors; check the chain.
	var actErr *sdktemporal.ActivityError
	if errors.As(err, &actErr) {
		cause := actErr.Unwrap()
		var inner *sdktemporal.ApplicationError
		if errors.As(cause, &inner) {
			return inner.Type() == errType
		}
	}
	return false
}

func emit(ctx sdkworkflow.Context, runID, eventType string, payload map[string]any) {
	in := RecordRunEventInput{RunID: runID, EventType: eventType, Payload: observability.Scrub(payload)}
	_ = sdkworkflow.ExecuteActivity(shortOpts(ctx), ActivityRecordRunEvent, in).Get(shortOpts(ctx), nil)
}

func markRun(ctx sdkworkflow.Context, runID string, status runs.Status, eventType string, payload map[string]any, mutate func(in *MarkRunStatusInput)) error {
	in := MarkRunStatusInput{RunID: runID, Status: string(status), EventType: eventType, Payload: observability.Scrub(payload)}
	if mutate != nil {
		mutate(&in)
	}
	sctx := shortOpts(ctx)
	return sdkworkflow.ExecuteActivity(sctx, ActivityMarkRunStatus, in).Get(sctx, nil)
}

// BackfillWorkflow runs one immutable backfill run.
//
// Deterministic: all reads of time use workflow.Now; no direct network calls;
// all side effects are activities; shared state mutated only inside workflow
// coroutines. Signals: pause, resume, cancel. Pause/resume/cancel take effect
// at batch boundaries; an in-flight batch completes (its destination write,
// if committed, is recorded; checkpoint advances only for confirmed batches).
func BackfillWorkflow(ctx sdkworkflow.Context, in BackfillInput) (BackfillResult, error) {
	runID := in.RunID
	result := BackfillResult{RunID: runID, Status: string(runs.StatusRunning)}

	cfg := in.ConfigSnapshot
	maxAttempts := cfg.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 5
	}

	batchOpts := sdkworkflow.WithActivityOptions(ctx, sdkworkflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		HeartbeatTimeout:    60 * time.Second,
		RetryPolicy:         sdkRetryPolicy(DefaultRetryPolicy(maxAttempts)),
	})

	// --- Lifecycle start ------------------------------------------------------
	if err := markRun(ctx, runID, runs.StatusRunning, runs.EventRunStarted, map[string]any{
		"job_id": in.JobID, "project_id": in.ProjectID,
	}, func(m *MarkRunStatusInput) { m.SetStartedAt = true }); err != nil {
		return result, err
	}

	failRun := func(err error, errCode string) (BackfillResult, error) {
		msg := ""
		if err != nil {
			msg = observability.SafeError(err)
		}
		result.Status = string(runs.StatusFailed)
		result.ErrorCode = errCode
		result.ErrorMessage = msg
		result.BatchesFailed++
		status := runs.StatusFailed
		eventType := runs.EventRunFailed
		if appErrType(err, ErrTypeUncertain) {
			status = runs.StatusNeedsReconciliation
			result.Status = string(status)
			result.NeedsReconciliation = true
			eventType = runs.EventNeedsReconciliation
		}
		_ = markRun(ctx, runID, status, eventType, map[string]any{
			"error_code": errCode, "error": msg,
		}, func(m *MarkRunStatusInput) {
			m.SetFinishedAt = true
			m.ErrorCode = &errCode
			m.ErrorMessage = &msg
		})
		return result, err
	}

	// --- Validate ---------------------------------------------------------------
	{
		sctx := shortOpts(ctx)
		if err := sdkworkflow.ExecuteActivity(sctx, ActivityValidateEndpoints, in).Get(sctx, nil); err != nil {
			return failRun(err, "validation_failed")
		}
	}

	// --- Partitions --------------------------------------------------------------
	var partitions []Partition
	{
		sctx := shortOpts(ctx)
		if err := sdkworkflow.ExecuteActivity(sctx, ActivityPlanPartitions, in).Get(sctx, &partitions); err != nil {
			return failRun(err, "plan_failed")
		}
	}
	if len(partitions) == 0 {
		partitions = []Partition{{ID: PartitionDefault}}
	}

	// --- Signals -------------------------------------------------------------------
	pauseCh := sdkworkflow.GetSignalChannel(ctx, SignalPause)
	resumeCh := sdkworkflow.GetSignalChannel(ctx, SignalResume)
	cancelCh := sdkworkflow.GetSignalChannel(ctx, SignalCancel)

	paused := false
	cancelled := false

	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	partitionDone := false
	_ = partitionDone

	// Per-partition processing (v1: partitions processed sequentially; each
	// partition is independently checkpointed and restartable).
	for _, partition := range partitions {
		partitionID := partition.ID
		if partitionID == "" {
			partitionID = PartitionDefault
		}
		batchSeq := 0
		for {
			// --- Cancel check at batch boundary ----------------------------------
			if !cancelled && cancelCh.ReceiveAsync(nil) {
				cancelled = true
			}
			if cancelled {
				result.Status = string(runs.StatusCancelled)
				_ = markRun(ctx, runID, runs.StatusCancelled, runs.EventRunCancelled, map[string]any{
					"partition_id": partitionID, "batch_seq": batchSeq,
				}, func(m *MarkRunStatusInput) { m.SetFinishedAt = true })
				return result, nil
			}

			// --- Pause check at batch boundary ------------------------------------
			if !paused && pauseCh.ReceiveAsync(nil) {
				paused = true
				_ = markRun(ctx, runID, runs.StatusPaused, runs.EventRunPaused, map[string]any{
					"partition_id": partitionID, "batch_seq": batchSeq,
				}, nil)
			}
			if paused {
				// Keep run status paused while waiting; checkpoint retains
				// last committed batch; resume continues from checkpoint.
				var discard any
				resumeReceived := false
				cancelReceived := false
				sel := sdkworkflow.NewSelector(ctx)
				sel.AddReceive(resumeCh, func(c sdkworkflow.ReceiveChannel, _ bool) { c.Receive(ctx, &discard); resumeReceived = true })
				sel.AddReceive(cancelCh, func(c sdkworkflow.ReceiveChannel, _ bool) { c.Receive(ctx, &discard); cancelReceived = true })
				sel.Select(ctx)
				if cancelReceived {
					cancelled = true
					continue
				}
				if resumeReceived {
					paused = false
					_ = markRun(ctx, runID, runs.StatusRunning, runs.EventRunResumed, map[string]any{
						"partition_id": partitionID, "batch_seq": batchSeq,
					}, nil)
				}
				continue
			}

			// --- Process one bounded batch ------------------------------------------
			batchInput := BatchInput{
				RunID:                 runID,
				JobID:                 in.JobID,
				ProjectID:             in.ProjectID,
				PartitionID:           partitionID,
				BatchSeq:              batchSeq,
				ConfigSnapshot:        in.ConfigSnapshot,
				SourceConnection:      in.SourceConnection,
				DestinationConnection: in.DestinationConnection,
				BatchSize:             batchSize,
			}

			var br BatchResult
			if err := sdkworkflow.ExecuteActivity(batchOpts, ActivityReadTransformWrite, batchInput).Get(ctx, &br); err != nil {
				// Batch failed after bounded retries. Classify for final state.
				return failRun(err, "batch_failed")
			}
			if br.Skipped {
				break // partition drained
			}

			result.BatchesCompleted++
			result.SourceCount += int64(br.SourceCount)
			result.DestinationCount += int64(br.DestinationCount)
			if br.CheckpointPosition != "" {
				result.CheckpointPosition = br.CheckpointPosition
			}
			batchSeq++

			// Optional pacing / rate limiting between batches.
			if cfg.RateLimitPerSec > 0 && br.SourceCount > 0 {
				// Pace roughly to rate limit; destination backpressure also
				// applies inside connectors. workflow.Sleep is replay-safe.
				perBatch := time.Duration(float64(br.SourceCount) / cfg.RateLimitPerSec * float64(time.Second))
				if perBatch > 0 {
					_ = sdkworkflow.Sleep(ctx, perBatch)
				}
			}
		}
	}

	// --- Final reconciliation ---------------------------------------------------
	needsReconciliation := false
	if result.BatchesCompleted > 0 {
		sctx := shortOpts(ctx)
		var committed []BatchSummary
		if err := sdkworkflow.ExecuteActivity(sctx, ActivityListBatches, ListBatchesInput{RunID: runID, Status: "committed"}).Get(sctx, &committed); err == nil {
			for _, b := range committed {
				var rr ReconcileBatchResult
				partitionID := b.PartitionID
				if partitionID == "" {
					partitionID = PartitionDefault
				}
				err := sdkworkflow.ExecuteActivity(sctx, ActivityReconcileBatch, ReconcileBatchInput{
					RunID:                 runID,
					BatchID:               b.ID,
					PartitionID:           partitionID,
					DestinationConnection: in.DestinationConnection,
					ConfigSnapshot:        in.ConfigSnapshot,
				}).Get(sctx, &rr)
				if err != nil || !rr.Committed {
					needsReconciliation = true
					emit(ctx, runID, runs.EventNeedsReconciliation, map[string]any{
						"batch_id": b.ID, "phase": "final_reconciliation", "status": rr.Status,
					})
					// Record discrepancy per batch; run marked
					// needs-reconciliation rather than silently completed.
				}
			}
		}
	}

	if needsReconciliation {
		result.Status = string(runs.StatusNeedsReconciliation)
		result.NeedsReconciliation = true
		errMsg := "final reconciliation found discrepancies"
		errCode := "reconciliation_discrepancy"
		_ = markRun(ctx, runID, runs.StatusNeedsReconciliation, runs.EventNeedsReconciliation, map[string]any{}, func(m *MarkRunStatusInput) {
			m.SetFinishedAt = true
			m.ErrorCode = &errCode
			m.ErrorMessage = &errMsg
		})
		return result, nil
	}

	result.Status = string(runs.StatusCompleted)
	_ = markRun(ctx, runID, runs.StatusCompleted, runs.EventRunCompleted, map[string]any{
		"batches_completed":   result.BatchesCompleted,
		"source_count":        result.SourceCount,
		"destination_count":   result.DestinationCount,
		"checkpoint_position": result.CheckpointPosition,
	}, func(m *MarkRunStatusInput) { m.SetFinishedAt = true })
	return result, nil
}

// Register registers workflow + activities on a worker.
func Register(w sdkworker.Worker, a *Activities) {
	w.RegisterWorkflow(BackfillWorkflow)
	w.RegisterActivityWithOptions(a.ValidateEndpoints, sdkactivity.RegisterOptions{Name: ActivityValidateEndpoints})
	w.RegisterActivityWithOptions(a.PlanPartitions, sdkactivity.RegisterOptions{Name: ActivityPlanPartitions})
	w.RegisterActivityWithOptions(a.ReadTransformWrite, sdkactivity.RegisterOptions{Name: ActivityReadTransformWrite})
	w.RegisterActivityWithOptions(a.ReconcileBatch, sdkactivity.RegisterOptions{Name: ActivityReconcileBatch})
	w.RegisterActivityWithOptions(a.ListBatches, sdkactivity.RegisterOptions{Name: ActivityListBatches})
	w.RegisterActivityWithOptions(a.MarkRunStatus, sdkactivity.RegisterOptions{Name: ActivityMarkRunStatus})
	w.RegisterActivityWithOptions(a.RecordRunEvent, sdkactivity.RegisterOptions{Name: ActivityRecordRunEvent})
}

// RegisterWorkflowOnly registers only the workflow (API-side tests etc.).
func RegisterWorkflowOnly(w sdkworker.Worker) { w.RegisterWorkflow(BackfillWorkflow) }
