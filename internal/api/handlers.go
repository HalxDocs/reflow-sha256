package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/HalxDocs/reflow/internal/auth"

	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/runs"
	temporalx "github.com/HalxDocs/reflow/internal/temporal"
)

// --- Connections ---------------------------------------------------------------

// CreateConnectionRequest registers connection metadata. Secrets are passed
// by secret_ref only; plaintext secret keys are rejected.
type CreateConnectionRequest struct {
	ProjectID string         `json:"project_id,omitempty"`
	Name      string         `json:"name"`
	Kind      string         `json:"kind"`
	SecretRef string         `json:"secret_ref,omitempty"`
	Config    map[string]any `json:"config_json,omitempty"`
	CreatedBy string         `json:"created_by,omitempty"`
}

func (s *Server) createConnection(w http.ResponseWriter, r *http.Request) {
	var req CreateConnectionRequest
	if !s.readJSON(w, r, &req) {
		return
	}
	projectID, ok := s.projectID(w, r, req.ProjectID)
	if !ok {
		return
	}
	if req.Config == nil {
		req.Config = map[string]any{}
	}
	conn := jobs.Connection{
		ID:        uuid.NewString(),
		ProjectID: projectID,
		Name:      strings.TrimSpace(req.Name),
		Kind:      req.Kind,
		SecretRef: req.SecretRef,
		Config:    req.Config,
		CreatedAt: time.Now().UTC(),
		CreatedBy: actorOf(r),
	}
	if req.CreatedBy != "" {
		conn.CreatedBy = req.CreatedBy
	}
	if err := conn.Validate(); err != nil {
		writeError(w, r, http.StatusUnprocessableEntity, "validation", observability.SafeError(err))
		return
	}
	if err := s.d.Connections.Create(r.Context(), conn); err != nil {
		if strings.Contains(err.Error(), "unique") || strings.Contains(err.Error(), "duplicate") {
			writeError(w, r, http.StatusConflict, "conflict", "a connection with this name already exists in the project")
			return
		}
		writeError(w, r, http.StatusInternalServerError, "internal", observability.SafeError(err))
		return
	}
	s.audit(r.Context(), r, "connection.create", "connection", conn.ID, projectID, map[string]any{"name": conn.Name, "kind": conn.Kind})
	// Response excludes any secrets; only references.
	writeJSON(w, http.StatusCreated, conn)
}

func (s *Server) listConnections(w http.ResponseWriter, r *http.Request) {
	projectID, ok := s.projectID(w, r, r.URL.Query().Get("project_id"))
	if !ok {
		return
	}
	kind := r.URL.Query().Get("kind")
	list, err := s.d.Connections.List(r.Context(), jobs.ConnectionFilter{ProjectID: projectID, Kind: kind})
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal", observability.SafeError(err))
		return
	}
	writeJSON(w, 200, map[string]any{"connections": list})
}

func (s *Server) getConnection(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		// custom dispatcher may set it in query
		id = r.URL.Query().Get("id")
	}
	c, err := s.d.Connections.Get(r.Context(), id)
	if isNotFound(err) {
		notFound(w, r, "connection")
		return
	}
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	if !auth.CanAccessProject(r.Context(), c.ProjectID) {
		writeError(w, r, http.StatusForbidden, "forbidden", "no access to project")
		return
	}
	writeJSON(w, 200, c)
}

// --- Jobs ------------------------------------------------------------------------

// CreateJobRequest creates a job.
type CreateJobRequest struct {
	ProjectID string `json:"project_id,omitempty"`
	Name      string `json:"name"`

	SourceConnectionID   string `json:"source_connection_id,omitempty"`
	SourceConnectionName string `json:"source_connection_name,omitempty"`

	DestinationConnectionID   string `json:"destination_connection_id,omitempty"`
	DestinationConnectionName string `json:"destination_connection_name,omitempty"`

	Config jobs.JobConfig `json:"config"`

	CreatedBy string `json:"created_by,omitempty"`
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var req CreateJobRequest
	if !s.readJSON(w, r, &req) {
		return
	}
	projectID, ok := s.projectID(w, r, req.ProjectID)
	if !ok {
		return
	}
	if strings.TrimSpace(req.Name) == "" {
		writeError(w, r, 422, "validation", "name is required")
		return
	}

	cfg := req.Config
	if cfg.BatchSize == 0 {
		d := jobs.DefaultJobConfig()
		// Fill conservative defaults for unset scalar fields only.
		cfg.BatchSize = d.BatchSize
		cfg.Concurrency = d.Concurrency
		cfg.MaxAttempts = d.MaxAttempts
		if cfg.WriteSemantics == "" {
			cfg.WriteSemantics = d.WriteSemantics
		}
		if cfg.CheckpointStrategy == "" {
			cfg.CheckpointStrategy = d.CheckpointStrategy
		}
		if cfg.ConsistencyModel == "" {
			cfg.ConsistencyModel = d.ConsistencyModel
		}
		if cfg.Source.KeyType == "" {
			cfg.Source.KeyType = d.Source.KeyType
		}
		if cfg.Source.Kind == "" {
			cfg.Source.Kind = d.Source.Kind
		}
		if cfg.Destination.Kind == "" {
			cfg.Destination.Kind = d.Destination.Kind
		}
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 5
	}

	srcConn, err := s.resolveConnection(r.Context(), projectID, firstNonEmpty(req.SourceConnectionID, req.SourceConnectionName),
		jobs.ConnectionKindPostgres, jobs.ConnectionKindMemory)
	if err != nil {
		writeError(w, r, 422, "validation", "source connection: "+observability.SafeError(err))
		return
	}
	dstConn, err := s.resolveConnection(r.Context(), projectID, firstNonEmpty(req.DestinationConnectionID, req.DestinationConnectionName),
		jobs.ConnectionKindSnowflake, jobs.ConnectionKindMemory)
	if err != nil {
		writeError(w, r, 422, "validation", "destination connection: "+observability.SafeError(err))
		return
	}

	cfg.Source.Kind = sourceKindOf(srcConn.Kind)
	cfg.Destination.Kind = destKindOf(dstConn.Kind)

	if err := cfg.Validate(); err != nil {
		writeError(w, r, 422, "validation", observability.SafeError(err))
		return
	}

	now := time.Now().UTC()
	job := jobs.Job{
		ID:                      uuid.NewString(),
		ProjectID:               projectID,
		Name:                    strings.TrimSpace(req.Name),
		SourceConnectionID:      srcConn.ID,
		DestinationConnectionID: dstConn.ID,
		Config:                  cfg,
		Version:                 1,
		CreatedAt:               now,
		UpdatedAt:               now,
		CreatedBy:               actorOf(r),
	}
	if err := s.d.Jobs.Create(r.Context(), job); err != nil {
		if strings.Contains(err.Error(), "unique") || strings.Contains(err.Error(), "duplicate") {
			writeError(w, r, http.StatusConflict, "conflict", "a job with this name already exists in the project")
			return
		}
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	s.audit(r.Context(), r, "job.create", "job", job.ID, projectID, map[string]any{"name": job.Name})
	writeJSON(w, http.StatusCreated, job)
}

func sourceKindOf(k string) string {
	if k == jobs.ConnectionKindMemory {
		return jobs.ConnectionKindMemory
	}
	return jobs.ConnectionKindPostgres
}
func destKindOf(k string) string {
	if k == jobs.ConnectionKindMemory {
		return jobs.ConnectionKindMemory
	}
	return jobs.ConnectionKindSnowflake
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *Server) resolveConnection(ctx context.Context, projectID, idOrName string, kinds ...string) (jobs.Connection, error) {
	if idOrName == "" {
		return jobs.Connection{}, fmt.Errorf("connection id or name is required")
	}
	var conn jobs.Connection
	var err error
	// Try id first, then name.
	if conn, err = s.d.Connections.Get(ctx, idOrName); err != nil {
		if conn2, err2 := s.d.Connections.GetByName(ctx, projectID, idOrName); err2 == nil {
			conn = conn2
		} else if err2 != nil && isNotFound(err) {
			return jobs.Connection{}, err2
		} else if err2 != nil {
			return jobs.Connection{}, err2
		} else {
			return jobs.Connection{}, err
		}
	}
	if conn.ProjectID != projectID {
		return jobs.Connection{}, fmt.Errorf("connection %q is not in project %q", idOrName, projectID)
	}
	if len(kinds) > 0 {
		match := false
		for _, k := range kinds {
			if conn.Kind == k {
				match = true
			}
		}
		if !match {
			return jobs.Connection{}, fmt.Errorf("connection kind %q not in %v", conn.Kind, kinds)
		}
	}
	return conn, nil
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request, id string) {
	j, err := s.d.Jobs.Get(r.Context(), id)
	if err != nil {
		// also allow name lookup
		if j2, err2 := s.d.Jobs.GetByName(r.Context(), s.d.ProjectID, id); err2 == nil {
			j = j2
		} else if isNotFound(err) {
			notFound(w, r, "job")
			return
		} else {
			writeError(w, r, 500, "internal", observability.SafeError(err))
			return
		}
	}
	if !auth.CanAccessProject(r.Context(), j.ProjectID) {
		writeError(w, r, http.StatusForbidden, "forbidden", "no access to project")
		return
	}
	writeJSON(w, 200, j)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	projectID, ok := s.projectID(w, r, r.URL.Query().Get("project_id"))
	if !ok {
		return
	}
	list, err := s.d.Jobs.List(r.Context(), jobs.JobFilter{ProjectID: projectID})
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	writeJSON(w, 200, map[string]any{"jobs": list})
}

func (s *Server) findJob(ctx context.Context, idOrName, projectID string) (jobs.Job, error) {
	if j, err := s.d.Jobs.Get(ctx, idOrName); err == nil {
		return j, nil
	}
	return s.d.Jobs.GetByName(ctx, projectID, idOrName)
}

// --- Validate + plan ---------------------------------------------------------------

// ValidateReport is returned by :validate.
type ValidateReport struct {
	JobID    string   `json:"job_id"`
	Valid    bool     `json:"valid"`
	Checks   []string `json:"checks"`
	Errors   []string `json:"errors,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

func (s *Server) validateJob(w http.ResponseWriter, r *http.Request, idOrName string) {
	projectID, _ := s.projectID(w, r, r.URL.Query().Get("project_id"))
	j, err := s.findJob(r.Context(), idOrName, projectID)
	if err != nil {
		if isNotFound(err) {
			notFound(w, r, "job")
			return
		}
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}

	report := ValidateReport{JobID: j.ID, Checks: []string{}}

	// 1. Configuration validation (non-destructive).
	if err := j.Config.Validate(); err != nil {
		report.Errors = append(report.Errors, observability.SafeError(err))
	} else {
		report.Checks = append(report.Checks, "configuration")
	}

	// 2. Connectivity + permissions + schema compatibility.
	if len(report.Errors) == 0 {
		a, err := s.activitiesFor(j.ID)
		if err != nil {
			report.Errors = append(report.Errors, observability.SafeError(err))
		} else {
			in, err := s.backfillInputFor(r.Context(), j, "validate", runs.ConnectionSnapshot{}, runs.ConnectionSnapshot{})
			if err != nil {
				report.Errors = append(report.Errors, observability.SafeError(err))
			} else if err := a.ValidateEndpoints(r.Context(), in); err != nil {
				report.Errors = append(report.Errors, observability.SafeError(err))
			} else {
				report.Checks = append(report.Checks, "connectivity", "credentials", "schema_compatibility", "required_permissions")
			}
		}
	}

	report.Valid = len(report.Errors) == 0
	s.audit(r.Context(), r, "job.validate", "job", j.ID, j.ProjectID, map[string]any{"valid": report.Valid})
	writeJSON(w, 200, report)
}

// PlanReport is returned by :plan. Non-destructive.
type PlanReport struct {
	JobID string `json:"job_id"`

	Source      string `json:"source"`
	Destination string `json:"destination"`

	SelectedRange    string `json:"selected_range,omitempty"`
	EstimatedRecords *int64 `json:"estimated_records,omitempty"`
	EstimatedBatches *int64 `json:"estimated_batches,omitempty"`

	BatchSize        int    `json:"batch_size"`
	Concurrency      int    `json:"concurrency"`
	BatchStrategy    string `json:"batch_strategy"`
	ConsistencyModel string `json:"consistency_model"`

	RateLimitPerSec float64 `json:"rate_limit_per_second"`
	WriteSemantics  string  `json:"write_semantics"`

	Risks          []string `json:"risks,omitempty"`
	NonDestructive bool     `json:"non_destructive"`

	Errors []string `json:"errors,omitempty"`
}

func (s *Server) planJob(w http.ResponseWriter, r *http.Request, idOrName string) {
	projectID, _ := s.projectID(w, r, r.URL.Query().Get("project_id"))
	j, err := s.findJob(r.Context(), idOrName, projectID)
	if err != nil {
		if isNotFound(err) {
			notFound(w, r, "job")
			return
		}
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}

	report := PlanReport{
		JobID:            j.ID,
		BatchSize:        j.Config.BatchSize,
		Concurrency:      j.Config.Concurrency,
		BatchStrategy:    "keyset",
		ConsistencyModel: j.Config.ConsistencyModel,
		RateLimitPerSec:  j.Config.RateLimitPerSec,
		WriteSemantics:   j.Config.WriteSemantics,
		NonDestructive:   true,
	}
	if report.BatchSize <= 0 {
		report.BatchSize = 1000
	}
	if report.Concurrency <= 0 {
		report.Concurrency = 1
	}

	srcConn, err := s.d.Connections.Get(r.Context(), j.SourceConnectionID)
	if err != nil {
		report.Errors = append(report.Errors, observability.SafeError(err))
		writeJSON(w, 200, report)
		return
	}
	report.Source = srcConn.Kind + ":" + srcConn.Name
	dstConn, err := s.d.Connections.Get(r.Context(), j.DestinationConnectionID)
	if err != nil {
		report.Errors = append(report.Errors, observability.SafeError(err))
		writeJSON(w, 200, report)
		return
	}
	report.Destination = dstConn.Kind + ":" + dstConn.Name + ":" + firstNonEmpty(j.Config.Destination.Schema, stringFrom(dstConn.Config, "schema")) + "." + j.Config.Destination.Table

	// Connector-level estimates (non-destructive).
	spec := temporalx.ReadSpecFromConfig(j.Config, temporalSnapshot(srcConn))
	source, err := temporalx.DefaultSourceFactory(s.d.Secrets)(r.Context(), temporalSnapshot(srcConn), spec)
	if err != nil {
		report.Errors = append(report.Errors, observability.SafeError(err))
		writeJSON(w, 200, report)
		return
	}
	defer func() { _ = source.Close(r.Context()) }()
	p, err := source.Plan(r.Context(), spec)
	if err != nil {
		report.Errors = append(report.Errors, observability.SafeError(err))
		writeJSON(w, 200, report)
		return
	}
	report.EstimatedRecords = p.EstimatedRecords
	report.EstimatedBatches = p.EstimatedBatches
	report.SelectedRange = p.SelectedRange
	if p.BatchStrategy != "" {
		report.BatchStrategy = p.BatchStrategy
	}
	if p.ConsistencyModel != "" {
		report.ConsistencyModel = p.ConsistencyModel
	}
	report.Risks = p.Risks

	// Source-level risks from config.
	if j.Config.Source.EndKey == nil && j.Config.Source.StartKey == nil {
		report.Risks = append(report.Risks, "full-table backfill; consider bounded ranges for very large tables")
	}
	s.audit(r.Context(), r, "job.plan", "job", j.ID, j.ProjectID, nil)
	writeJSON(w, 200, report)
}

func stringFrom(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func temporalSnapshot(c jobs.Connection) temporalx.ConnectionSnapshot {
	return temporalx.ConnectionSnapshot{ID: c.ID, Kind: c.Kind, SecretRef: c.SecretRef, Config: c.Config}
}

func runConnSnapshot(c jobs.Connection) runs.ConnectionSnapshot {
	return runs.ConnectionSnapshot{ID: c.ID, Kind: c.Kind, SecretRef: c.SecretRef, Config: c.Config}
}

func (s *Server) activitiesFor(_ string) (*temporalx.Activities, error) {
	var sec secretsResolver
	if s.d.Secrets != nil {
		sec = s.d.Secrets
	}
	return &temporalx.Activities{Secrets: sec}, nil
}

// secretsResolver adapts; *secrets.Resolver satisfies.
type secretsResolver interface {
	Resolve(ctx context.Context, ref string) (string, error)
}

func (s *Server) backfillInputFor(ctx context.Context, j jobs.Job, runID string, _ runs.ConnectionSnapshot, _ runs.ConnectionSnapshot) (temporalx.BackfillInput, error) {
	srcConn, err := s.d.Connections.Get(ctx, j.SourceConnectionID)
	if err != nil {
		return temporalx.BackfillInput{}, err
	}
	dstConn, err := s.d.Connections.Get(ctx, j.DestinationConnectionID)
	if err != nil {
		return temporalx.BackfillInput{}, err
	}
	return temporalx.BackfillInput{
		RunID:                 runID,
		JobID:                 j.ID,
		ProjectID:             j.ProjectID,
		ConfigSnapshot:        j.Config,
		SourceConnection:      temporalSnapshot(srcConn),
		DestinationConnection: temporalSnapshot(dstConn),
	}, nil
}

// --- Runs ------------------------------------------------------------------------

// CreateRunResponse returns the created run.
type CreateRunResponse struct {
	Run runs.Run `json:"run"`
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request, idOrName string) {
	projectID, _ := s.projectID(w, r, r.URL.Query().Get("project_id"))
	j, err := s.findJob(r.Context(), idOrName, projectID)
	if err != nil {
		if isNotFound(err) {
			notFound(w, r, "job")
			return
		}
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	if !auth.CanAccessProject(r.Context(), j.ProjectID) {
		writeError(w, r, http.StatusForbidden, "forbidden", "no access to project")
		return
	}

	// Re-validate immutable snapshot at run creation.
	if err := j.Config.Validate(); err != nil {
		writeError(w, r, 422, "validation", observability.SafeError(err))
		return
	}
	if s.d.Temporal == nil {
		writeError(w, r, 500, "internal", "temporal client not configured")
		return
	}

	srcConn, err := s.d.Connections.Get(r.Context(), j.SourceConnectionID)
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	dstConn, err := s.d.Connections.Get(r.Context(), j.DestinationConnectionID)
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}

	// Freeze configuration + connection metadata; secrets stay as references.
	configSnapshot := deepCopyConfig(j.Config)
	runID := uuid.NewString()
	workflowID := "reflow-run-" + runID

	run := runs.Run{
		ID:                    runID,
		JobID:                 j.ID,
		ProjectID:             j.ProjectID,
		ConfigSnapshot:        configSnapshot,
		SourceConnection:      runConnSnapshot(srcConn),
		DestinationConnection: runConnSnapshot(dstConn),
		Status:                runs.StatusCreated,
		TemporalWorkflowID:    workflowID,
		CreatedAt:             time.Now().UTC(),
		CreatedBy:             actorOf(r),
	}
	if err := s.d.Runs.CreateRun(r.Context(), run); err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	_ = s.d.Runs.AppendRunEvent(r.Context(), runID, runs.EventRunCreated, map[string]any{
		"job_id": j.ID, "job_name": j.Name, "actor": actorOf(r),
	})

	in := temporalx.BackfillInput{
		RunID:                 runID,
		JobID:                 j.ID,
		ProjectID:             j.ProjectID,
		CreatedBy:             actorOf(r),
		ConfigSnapshot:        configSnapshot,
		SourceConnection:      temporalSnapshot(srcConn),
		DestinationConnection: temporalSnapshot(dstConn),
	}

	temporalRunID, err := s.d.Temporal.StartBackfill(r.Context(), in, workflowID)
	if err != nil {
		errMsg := observability.SafeError(err)
		errCode := "temporal_start_failed"
		failed := runs.StatusFailed
		_ = s.d.Runs.UpdateRunStatus(r.Context(), runID, runs.RunUpdate{Status: &failed, ErrorCode: &errCode, ErrorMessage: &errMsg})
		writeError(w, r, 500, "internal", errMsg)
		return
	}
	_ = s.d.Runs.UpdateRunStatus(r.Context(), runID, runs.RunUpdate{TemporalRunID: &temporalRunID})
	run.TemporalRunID = temporalRunID

	s.audit(r.Context(), r, "run.create", "run", runID, j.ProjectID, map[string]any{"job_id": j.ID, "workflow_id": workflowID})
	if s.d.Metrics != nil {
		s.d.Metrics.Inc(observability.MetricRunsStarted, 1)
	}
	writeJSON(w, http.StatusCreated, CreateRunResponse{Run: run})
}

func deepCopyConfig(cfg jobs.JobConfig) jobs.JobConfig {
	b, _ := json.Marshal(cfg)
	var out jobs.JobConfig
	_ = json.Unmarshal(b, &out)
	return out
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request, id string) {
	run, err := s.d.Runs.GetRun(r.Context(), id)
	if isNotFound(err) {
		notFound(w, r, "run")
		return
	}
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	if !auth.CanAccessProject(r.Context(), run.ProjectID) {
		writeError(w, r, http.StatusForbidden, "forbidden", "no access to project")
		return
	}
	writeJSON(w, 200, run)
}

func (s *Server) listJobRuns(w http.ResponseWriter, r *http.Request, idOrName string) {
	projectID, _ := s.projectID(w, r, r.URL.Query().Get("project_id"))
	j, err := s.findJob(r.Context(), idOrName, projectID)
	if err != nil {
		if isNotFound(err) {
			notFound(w, r, "job")
			return
		}
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	list, err := s.d.Runs.ListRuns(r.Context(), j.ID, 50)
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	writeJSON(w, 200, map[string]any{"runs": list})
}

func (s *Server) listRunBatches(w http.ResponseWriter, r *http.Request, runID string) {
	batches, err := s.d.Runs.ListBatches(r.Context(), runID, 1000)
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	writeJSON(w, 200, map[string]any{"batches": batches})
}

func (s *Server) listRunEvents(w http.ResponseWriter, r *http.Request, runID string) {
	events, err := s.d.Runs.ListRunEvents(r.Context(), runID, 1000)
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	writeJSON(w, 200, map[string]any{"events": events})
}

func (s *Server) runSignal(w http.ResponseWriter, r *http.Request, runID, verb string) {
	run, err := s.d.Runs.GetRun(r.Context(), runID)
	if isNotFound(err) {
		notFound(w, r, "run")
		return
	}
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	if s.d.Temporal == nil {
		writeError(w, r, 500, "internal", "temporal client not configured")
		return
	}
	switch verb {
	case "pause":
		err = s.d.Temporal.SignalPause(r.Context(), run.TemporalWorkflowID, run.TemporalRunID)
	case "resume":
		err = s.d.Temporal.SignalResume(r.Context(), run.TemporalWorkflowID, run.TemporalRunID)
	case "cancel":
		err = s.d.Temporal.SignalCancel(r.Context(), run.TemporalWorkflowID, run.TemporalRunID)
	default:
		writeError(w, r, 400, "invalid_request", "unknown verb "+verb)
		return
	}
	if err != nil {
		writeError(w, r, 500, "internal", observability.SafeError(err))
		return
	}
	s.audit(r.Context(), r, "run."+verb, "run", runID, run.ProjectID, nil)
	writeJSON(w, 202, map[string]any{"accepted": true, "verb": verb, "run_id": runID})
}

// --- Custom /v1 dispatcher ---------------------------------------------------------

func (s *Server) routeV1(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/")
	rest = strings.Trim(rest, "/")
	segs := strings.Split(rest, "/")
	if len(segs) == 0 || segs[0] == "" {
		notFound(w, r, "route")
		return
	}

	method := r.Method

	switch segs[0] {
	case "jobs":
		if len(segs) == 1 {
			switch method {
			case http.MethodPost:
				s.createJob(w, r)
			case http.MethodGet:
				s.listJobs(w, r)
			default:
				methodNotAllowed(w, r)
			}
			return
		}
		// /v1/jobs/{id...}
		idVerb := segs[1]
		id, verb, hasVerb := strings.Cut(idVerb, ":")
		if len(segs) == 2 {
			if hasVerb {
				if method != http.MethodPost {
					methodNotAllowed(w, r)
					return
				}
				switch verb {
				case "validate":
					s.validateJob(w, r, id)
				case "plan":
					s.planJob(w, r, id)
				default:
					notFound(w, r, "route")
				}
				return
			}
			if method == http.MethodGet {
				s.getJob(w, r, id)
				return
			}
			methodNotAllowed(w, r)
			return
		}
		if len(segs) == 3 && segs[2] == "runs" {
			if method == http.MethodPost {
				s.createRun(w, r, id)
				return
			}
			if method == http.MethodGet {
				s.listJobRuns(w, r, id)
				return
			}
			methodNotAllowed(w, r)
			return
		}
		notFound(w, r, "route")
		return

	case "runs":
		if len(segs) < 2 {
			notFound(w, r, "route")
			return
		}
		runIDVerb := segs[1]
		runID, verb, hasVerb := strings.Cut(runIDVerb, ":")
		if len(segs) == 2 {
			if hasVerb {
				if method != http.MethodPost {
					methodNotAllowed(w, r)
					return
				}
				s.runSignal(w, r, runID, verb)
				return
			}
			if method == http.MethodGet {
				s.getRun(w, r, runID)
				return
			}
			methodNotAllowed(w, r)
			return
		}
		if len(segs) == 3 && method == http.MethodGet {
			switch segs[2] {
			case "batches":
				s.listRunBatches(w, r, runID)
			case "events":
				s.listRunEvents(w, r, runID)
			default:
				notFound(w, r, "route")
			}
			return
		}
		notFound(w, r, "route")
		return
	}

	notFound(w, r, "route")
}

func methodNotAllowed(w http.ResponseWriter, r *http.Request) {
	writeError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
}
