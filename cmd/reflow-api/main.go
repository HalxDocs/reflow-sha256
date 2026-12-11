// reflow-api — HTTP control plane for Reflow.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HalxDocs/reflow/internal/api"
	"github.com/HalxDocs/reflow/internal/config"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/secrets"
	postgresx "github.com/HalxDocs/reflow/internal/storage/postgres"
	temporalx "github.com/HalxDocs/reflow/internal/temporal"
)

var version = "dev"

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

	// Fail fast on invalid configuration; secrets are never logged.
	if err := cfg.Validate(); err != nil {
		return err
	}
	logger.Info("starting reflow-api", "config", cfg.SafeSummary(), "version", version)

	ctx, cancel := context.WithCancel(context.Background())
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
		logger.Info("migrations applied")
	}

	store := postgresx.New(pool)
	if err := store.EnsureProject(ctx, cfg.ProjectID, cfg.ProjectName); err != nil {
		return err
	}

	temporalClient, err := temporalx.Dial(cfg.TemporalHostPort, cfg.TemporalNamespace)
	if err != nil {
		return err
	}
	defer temporalClient.Close()

	tclient := temporalx.NewClient(temporalClient, cfg.TemporalTaskQueue)

	sec := secrets.EnvFileResolver{AllowedFileRoots: cfg.SecretFileRoots}
	metrics := observability.NewRegistry()

	apiServer := api.New(api.Deps{
		Jobs:        store.Jobs(),
		Connections: store.Connections(),
		Runs:        store,
		Audit:       store,
		Temporal:    tclient,
		Secrets:     sec,
		Metrics:     metrics,
		Logger:      logger,
		APIToken:    cfg.APIToken,
		ProjectID:   cfg.ProjectID,
		Actor:       cfg.DefaultActor,
		ReadyCheck:  pool.Ping,
		Version:     version,
		// Rate limiting off by default locally; enable per deployment.
	})

	srv := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http listening", "addr", cfg.APIAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		logger.Info("shutdown requested", "signal", sig.String())
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	logger.Info("stopped cleanly")
	return nil
}
