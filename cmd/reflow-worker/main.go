// reflow-worker — Temporal worker executing BackfillWorkflow + activities.
//
// Kubernetes note: stateless Deployment; separate image; separate service
// account; readiness/liveness; graceful shutdown stops claiming new batches
// and lets in-flight activities finish or safely abandon; recovery relies on
// Temporal + the idempotent batch protocol, not pod restarts.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	sdkworker "go.temporal.io/sdk/worker"

	"github.com/HalxDocs/reflow/internal/config"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/secrets"
	postgresx "github.com/HalxDocs/reflow/internal/storage/postgres"
	temporalx "github.com/HalxDocs/reflow/internal/temporal"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "error", observability.SafeError(err))
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	logger := observability.NewLogger(os.Stdout, cfg.LogLevel)
	slog.SetDefault(logger)

	if err := cfg.Validate(); err != nil {
		return err
	}
	logger.Info("starting reflow-worker", "config", cfg.SafeSummary())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := postgresx.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if cfg.AutoMigrate {
		if err := postgresx.Migrate(ctx, pool); err != nil {
			return err
		}
	}

	store := postgresx.New(pool)

	temporalClient, err := temporalx.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace)
	if err != nil {
		return err
	}
	defer temporalClient.Close()

	sec := secrets.EnvFileResolver{AllowedFileRoots: cfg.SecretFileRoots}
	metrics := observability.NewRegistry()

	activities := &temporalx.Activities{
		Runs:        store,
		Checkpoints: postgresx.NewCheckpointStore(pool),
		Secrets:     sec,
		Metrics:     metrics,
		Logger:      logger,
	}

	w := sdkworker.New(temporalClient, cfg.TemporalTaskQueue, sdkworker.Options{
		// Bounded worker concurrency; per-job/per-connector/per-destination
		// limits are enforced inside connectors + workflow pacing.
		MaxConcurrentActivityExecutionSize:     10,
		MaxConcurrentWorkflowTaskExecutionSize: 5,
		WorkerStopTimeout:                      30 * time.Second,
	})
	temporalx.Register(w, activities)

	logger.Info("worker started", "task_queue", cfg.TemporalTaskQueue, "namespace", cfg.TemporalNamespace)
	// w.Run blocks until interrupt; it installs SIGINT/SIGTERM handling and
	// stops claiming new work; in-flight work is allowed to drain.
	return w.Run(sdkworker.InterruptCh())
}
