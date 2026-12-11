package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/runs"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := testDSN(t)
	pool, err := Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return New(pool)
}

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := firstNonEmpty(os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("DATABASE_URL"))
	if dsn == "" {
		t.Skip("set TEST_POSTGRES_DSN to run live PostgreSQL tests")
	}
	return dsn
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func seedProjectAndConnections(t *testing.T, s *Store, projectID string) (string, string) {
	t.Helper()
	if err := s.EnsureProject(t.Context(), projectID, projectID); err != nil {
		t.Fatal(err)
	}
	srcID := uuid.NewString()
	dstID := uuid.NewString()
	if err := s.CreateConnection(t.Context(), jobs.Connection{ID: srcID, ProjectID: projectID, Name: "src-" + srcID[:8], Kind: jobs.ConnectionKindMemory, CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateConnection(t.Context(), jobs.Connection{ID: dstID, ProjectID: projectID, Name: "dst-" + dstID[:8], Kind: jobs.ConnectionKindMemory, CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	return srcID, dstID
}

func TestMigrationsApplyAndIdempotent(t *testing.T) {
	s := testStore(t) // runs migrations
	// Running again must be a no-op.
	if err := Migrate(t.Context(), s.pool); err != nil {
		t.Fatal(err)
	}
	// Check tables.
	for _, table := range []string{"projects", "connections", "jobs", "runs", "partitions", "batches", "checkpoints", "audit_events", "run_events", "schema_migrations"} {
		var one int
		if err := s.pool.QueryRow(t.Context(), `SELECT 1 FROM information_schema.tables WHERE table_name=$1`, table).Scan(&one); err != nil {
			t.Fatalf("table %s missing: %v", table, err)
		}
	}
}

func TestConnectionRepoRoundTrip(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	if err := s.EnsureProject(t.Context(), projectID, projectID); err != nil {
		t.Fatal(err)
	}

	connRepo := s.Connections()
	id := uuid.NewString()
	conn := jobs.Connection{
		ID: id, ProjectID: projectID, Name: "src", Kind: jobs.ConnectionKindPostgres,
		SecretRef: "env://SOURCE_DB_DSN", Config: map[string]any{"host": "localhost"}, CreatedAt: time.Now().UTC(),
	}
	if err := connRepo.Create(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	got, err := connRepo.Get(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if got.SecretRef != "env://SOURCE_DB_DSN" || got.Config["host"] != "localhost" {
		t.Fatalf("got %+v", got)
	}

	byName, err := connRepo.GetByName(t.Context(), projectID, "src")
	if err != nil || byName.ID != id {
		t.Fatalf("by name: %+v %v", byName, err)
	}

	list, _ := connRepo.List(t.Context(), jobs.ConnectionFilter{ProjectID: projectID})
	if len(list) != 1 {
		t.Fatalf("list %d", len(list))
	}

	// Plaintext secret rejection.
	bad := conn
	bad.ID = uuid.NewString()
	bad.Name = "x"
	bad.Config = map[string]any{"password": "oops"}
	if err := connRepo.Create(t.Context(), bad); err == nil {
		t.Fatal("plaintext secret accepted")
	}
}

func TestJobRepoRoundTripAndVersion(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	srcID, dstID := seedProjectAndConnections(t, s, projectID)

	jobRepo := s.Jobs()
	cfg := jobs.DefaultJobConfig()
	cfg.Source.Kind = jobs.ConnectionKindMemory
	cfg.Source.Table = "customers"
	cfg.Destination.Kind = jobs.ConnectionKindMemory
	cfg.Destination.Table = "customers"
	cfg.WriteSemantics = jobs.WriteSemanticsAppend

	id := uuid.NewString()
	job := jobs.Job{
		ID: id, ProjectID: projectID, Name: "customer-backfill",
		SourceConnectionID: srcID, DestinationConnectionID: dstID,
		Config: cfg, Version: 1, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := jobRepo.Create(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	got, err := jobRepo.Get(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Config.BatchSize != cfg.BatchSize {
		t.Fatalf("config lost: %+v", got.Config)
	}

	byName, err := jobRepo.GetByName(t.Context(), projectID, "customer-backfill")
	if err != nil || byName.ID != id {
		t.Fatalf("by name %v", err)
	}

	// Update with correct version.
	got.Config.BatchSize = 500
	if err := jobRepo.Update(t.Context(), got, 1); err != nil {
		t.Fatalf("update v1: %v", err)
	}
	// Stale version rejected.
	if err := jobRepo.Update(t.Context(), got, 1); !errors.Is(err, connectors.ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	got2, _ := jobRepo.Get(t.Context(), id)
	if got2.Config.BatchSize != 500 {
		t.Fatalf("update not applied %d", got2.Config.BatchSize)
	}
	if got2.Version != 2 {
		t.Fatalf("version %d", got2.Version)
	}
}

func seedRun(t *testing.T, s *Store, projectID, runID string) runs.Run {
	t.Helper()
	srcID, dstID := seedProjectAndConnections(t, s, projectID)

	cfg := jobs.DefaultJobConfig()
	cfg.Source.Kind = jobs.ConnectionKindMemory
	cfg.Source.Table = "x"
	cfg.Destination.Kind = jobs.ConnectionKindMemory
	cfg.Destination.Table = "x"
	cfg.WriteSemantics = jobs.WriteSemanticsAppend

	jobID := uuid.NewString()
	if err := s.CreateJob(t.Context(), jobs.Job{
		ID: jobID, ProjectID: projectID, Name: "j-" + runID[:8], SourceConnectionID: srcID, DestinationConnectionID: dstID, Config: cfg, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	run := runs.Run{
		ID: runID, JobID: jobID, ProjectID: projectID, ConfigSnapshot: cfg,
		Status: runs.StatusCreated, TemporalWorkflowID: "wf-" + runID, CreatedAt: time.Now().UTC(),
	}
	if err := s.CreateRun(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	return run
}

func TestRunRepoAndBatchAndEvents(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	runID := uuid.NewString()
	seedRun(t, s, projectID, runID)

	got, err := s.GetRun(t.Context(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != runs.StatusCreated {
		t.Fatalf("status %q", got.Status)
	}

	running := runs.StatusRunning
	started := time.Now().UTC()
	if err := s.UpdateRunStatus(t.Context(), runID, runs.RunUpdate{Status: &running, StartedAt: &started}); err != nil {
		t.Fatal(err)
	}
	got, _ = s.GetRun(t.Context(), runID)
	if got.Status != runs.StatusRunning || got.StartedAt == nil {
		t.Fatalf("running %+v", got)
	}

	// Batch insert + update + list.
	fin := time.Now().UTC()
	b := runs.BatchRecord{ID: "b1-" + runID, RunID: runID, PartitionID: "partition-0", BatchKey: "100", Status: runs.BatchCommitted, Attempts: 1, SourceCount: 100, DestinationCount: 100, FinishedAt: &fin}
	if err := s.InsertBatch(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	b2 := b
	b2.Status = runs.BatchFailed
	b2.ErrorCode = "x"
	b2.ErrorMessage = "password=hunter2 something"
	if err := s.UpdateBatch(t.Context(), b2); err != nil {
		t.Fatal(err)
	}
	// Restore committed + scrubbed check separately.
	if err := s.UpdateBatch(t.Context(), b); err != nil {
		t.Fatal(err)
	}

	list, err := s.ListBatches(t.Context(), runID, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("batches %d runID=%s", len(list), runID)
	}

	// Scrubbed error persistence check on a failed batch id.
	if err := s.InsertBatch(t.Context(), runs.BatchRecord{ID: "b2-" + runID, RunID: runID, PartitionID: "partition-0", BatchKey: "200", Status: runs.BatchFailed, ErrorCode: "x", ErrorMessage: "password=hunter2 failed"}); err != nil {
		t.Fatal(err)
	}
	list, _ = s.ListBatches(t.Context(), runID, 100)
	for _, bb := range list {
		if bb.ID == "b2-"+runID && strings.Contains(bb.ErrorMessage, "hunter2") {
			t.Fatalf("secret in error message: %q", bb.ErrorMessage)
		}
	}

	// Events + scrubbing.
	if err := s.AppendRunEvent(t.Context(), runID, runs.EventBatchCommitted, map[string]any{"batch_id": "b1-" + runID, "password": "hunter2"}); err != nil {
		t.Fatal(err)
	}
	events, err := s.ListRunEvents(t.Context(), runID, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		t.Fatal("no events")
	}
	last := events[len(events)-1]
	if last.Payload["password"] != "[REDACTED]" {
		t.Fatalf("secret payload not scrubbed: %+v", last.Payload)
	}
}

func TestCheckpointStoreAdvanceMonotonicAndVersion(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	runID := uuid.NewString()
	seedRun(t, s, projectID, runID)

	cs := NewCheckpointStore(s.pool)
	key := checkpoint.CheckpointKey{JobID: "j", RunID: runID, PartitionID: "partition-0", KeyType: checkpoint.KeyTypeInteger}

	cur, err := cs.Load(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if cur.Version != 0 {
		t.Fatalf("fresh version %d", cur.Version)
	}

	k1 := "1"
	if err := cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k1, Version: cur.Version, JobID: "j", RunID: runID, PartitionID: "partition-0"}); err != nil {
		t.Fatalf("advance1: %v", err)
	}

	cur, _ = cs.Load(t.Context(), key)
	if cur.Version != 1 || cur.LastCommittedKey == nil || *cur.LastCommittedKey != "1" {
		t.Fatalf("after advance %+v", cur)
	}

	// backwards
	k0 := "0"
	if err := cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k0, Version: cur.Version}); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("backwards: %v", err)
	}
	// stale version
	k2 := "2"
	if err := cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k2, Version: 0}); !errors.Is(err, checkpoint.ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	// numeric ordering: committed=1; can't go back; can go to 10 but not... test numeric 10 then reject 9
	k10 := "10"
	if err := cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k10, Version: cur.Version}); err != nil {
		t.Fatal(err)
	}
	cur, _ = cs.Load(t.Context(), key)
	k9 := "9"
	if err := cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k9, Version: cur.Version}); !errors.Is(err, checkpoint.ErrCheckpointBackwards) {
		t.Fatalf("numeric backwards 10->9: %v", err)
	}
}

func TestCheckpointStoreConcurrentAdvance(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	runID := uuid.NewString()
	seedRun(t, s, projectID, runID)

	cs := NewCheckpointStore(s.pool)
	key := checkpoint.CheckpointKey{JobID: "j", RunID: runID, PartitionID: "partition-0", KeyType: checkpoint.KeyTypeInteger}

	k1, k2 := "1", "2"
	errCh := make(chan error, 2)
	go func() {
		errCh <- cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k1, Version: 0})
	}()
	go func() {
		errCh <- cs.Advance(t.Context(), key, checkpoint.Checkpoint{LastCommittedKey: &k2, Version: 0})
	}()
	e1, e2 := <-errCh, <-errCh
	successes := 0
	for _, e := range []error{e1, e2} {
		if e == nil {
			successes++
		} else if !errors.Is(e, checkpoint.ErrVersionConflict) && !errors.Is(e, checkpoint.ErrCheckpointBackwards) {
			t.Fatalf("unexpected %v", e)
		}
	}
	if successes != 1 {
		t.Fatalf("winners %d errs %v %v", successes, e1, e2)
	}
}

func TestAuditEventsAppendAndScrub(t *testing.T) {
	s := testStore(t)
	projectID := uuid.NewString()
	if err := s.EnsureProject(t.Context(), projectID, "p"); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendAudit(t.Context(), jobs.AuditEvent{
		Actor: "halxdocs", Action: "job.create", ResourceType: "job", ResourceID: "j1-" + projectID, ProjectID: projectID,
		Metadata: map[string]any{"name": "x", "password": "hunter2"}, OccurredAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	events, err := s.ListAudit(t.Context(), "job", "j1-"+projectID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("audit %d", len(events))
	}
	if events[0].Metadata["password"] != "[REDACTED]" {
		t.Fatalf("audit scrub: %+v", events[0].Metadata)
	}
}

func TestConcurrentMigrations(t *testing.T) {
	dsn := testDSN(t)
	// Create a scratch database.
	admin, err := Open(t.Context(), replaceDBName(dsn, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	scratchName := randNameReflow("reflow_mig")
	if _, err := admin.Exec(t.Context(), `CREATE DATABASE `+scratchName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+scratchName+` WITH (FORCE)`)
	})

	scratchDSN := replaceDBName(dsn, scratchName)
	pool, err := Open(t.Context(), scratchDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	const workers = 4
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() { errCh <- Migrate(context.Background(), pool) }()
	}
	for i := 0; i < workers; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent migrate %d: %v", i, err)
		}
	}
	// Re-run on shared pool; no-op.
	if err := Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
}

func randNameReflow(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, rand.Intn(1_000_000))
}

func replaceDBName(dsn, name string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	u.Path = "/" + name
	return u.String()
}
