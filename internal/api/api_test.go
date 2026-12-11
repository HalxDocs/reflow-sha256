package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/runs"
	temporalx "github.com/HalxDocs/reflow/internal/temporal"
)

// --- fakes -------------------------------------------------------------------

type memConnRepo struct {
	mu    sync.Mutex
	conns map[string]jobs.Connection
}

func newMemConnRepo() *memConnRepo { return &memConnRepo{conns: map[string]jobs.Connection{}} }

func (m *memConnRepo) Create(_ context.Context, c jobs.Connection) error {
	if err := c.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.conns {
		if e.ProjectID == c.ProjectID && e.Name == c.Name {
			return errConflict
		}
	}
	m.conns[c.ID] = c
	return nil
}
func (m *memConnRepo) Get(_ context.Context, id string) (jobs.Connection, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.conns[id]; ok {
		return c, nil
	}
	return jobs.Connection{}, connectors.ErrNotFound
}
func (m *memConnRepo) GetByName(_ context.Context, projectID, name string) (jobs.Connection, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.conns {
		if c.ProjectID == projectID && c.Name == name {
			return c, nil
		}
	}
	return jobs.Connection{}, connectors.ErrNotFound
}
func (m *memConnRepo) List(_ context.Context, filter jobs.ConnectionFilter) ([]jobs.Connection, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []jobs.Connection
	for _, c := range m.conns {
		if filter.ProjectID != "" && c.ProjectID != filter.ProjectID {
			continue
		}
		if filter.Kind != "" && c.Kind != filter.Kind {
			continue
		}
		out = append(out, c)
	}
	return out, nil
}

var errConflict = &ConflictError{}

type ConflictError struct{}

func (e *ConflictError) Error() string { return "unique constraint: duplicate" }

type memJobRepo struct {
	mu   sync.Mutex
	jobs map[string]jobs.Job
}

func newMemJobRepo() *memJobRepo { return &memJobRepo{jobs: map[string]jobs.Job{}} }

func (m *memJobRepo) Create(_ context.Context, j jobs.Job) error {
	if err := j.Config.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	return nil
}
func (m *memJobRepo) Get(_ context.Context, id string) (jobs.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j, ok := m.jobs[id]; ok {
		return j, nil
	}
	return jobs.Job{}, connectors.ErrNotFound
}
func (m *memJobRepo) GetByName(_ context.Context, projectID, name string) (jobs.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, j := range m.jobs {
		if j.ProjectID == projectID && j.Name == name {
			return j, nil
		}
	}
	return jobs.Job{}, connectors.ErrNotFound
}
func (m *memJobRepo) List(_ context.Context, filter jobs.JobFilter) ([]jobs.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []jobs.Job
	for _, j := range m.jobs {
		if filter.ProjectID == "" || j.ProjectID == filter.ProjectID {
			out = append(out, j)
		}
	}
	return out, nil
}
func (m *memJobRepo) Update(_ context.Context, j jobs.Job, expectedVersion int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.jobs[j.ID]
	if !ok {
		return connectors.ErrNotFound
	}
	if cur.Version != expectedVersion {
		return connectors.ErrVersionConflict
	}
	j.Version = cur.Version + 1
	m.jobs[j.ID] = j
	return nil
}

type memRunRepo struct {
	mu     sync.Mutex
	runs   map[string]runs.Run
	batch  map[string][]runs.BatchRecord
	events map[string][]runs.RunEvent
}

func newMemRunRepo() *memRunRepo {
	return &memRunRepo{runs: map[string]runs.Run{}, batch: map[string][]runs.BatchRecord{}, events: map[string][]runs.RunEvent{}}
}

func (m *memRunRepo) CreateRun(_ context.Context, r runs.Run) error {
	m.mu.Lock()
	m.runs[r.ID] = r
	m.mu.Unlock()
	return nil
}
func (m *memRunRepo) GetRun(_ context.Context, id string) (runs.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.runs[id]; ok {
		return r, nil
	}
	return runs.Run{}, connectors.ErrNotFound
}
func (m *memRunRepo) ListRuns(_ context.Context, jobID string, _ int) ([]runs.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []runs.Run
	for _, r := range m.runs {
		if jobID == "" || r.JobID == jobID {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}
func (m *memRunRepo) UpdateRunStatus(_ context.Context, id string, u runs.RunUpdate) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[id]
	if !ok {
		return connectors.ErrNotFound
	}
	if u.Status != nil {
		r.Status = *u.Status
	}
	if u.TemporalRunID != nil {
		r.TemporalRunID = *u.TemporalRunID
	}
	if u.ErrorCode != nil {
		r.ErrorCode = *u.ErrorCode
	}
	if u.ErrorMessage != nil {
		r.ErrorMessage = *u.ErrorMessage
	}
	m.runs[id] = r
	return nil
}
func (m *memRunRepo) InsertBatch(_ context.Context, b runs.BatchRecord) error {
	m.mu.Lock()
	m.batch[b.RunID] = append(m.batch[b.RunID], b)
	m.mu.Unlock()
	return nil
}
func (m *memRunRepo) UpdateBatch(context.Context, runs.BatchRecord) error { return nil }
func (m *memRunRepo) ListBatches(_ context.Context, runID string, _ int) ([]runs.BatchRecord, error) {
	return m.batch[runID], nil
}
func (m *memRunRepo) AppendRunEvent(_ context.Context, runID, eventType string, payload map[string]any) error {
	m.mu.Lock()
	m.events[runID] = append(m.events[runID], runs.RunEvent{RunID: runID, EventType: eventType, Payload: payload, OccurredAt: time.Now().UTC()})
	m.mu.Unlock()
	return nil
}
func (m *memRunRepo) ListRunEvents(_ context.Context, runID string, _ int) ([]runs.RunEvent, error) {
	return m.events[runID], nil
}

type memAudit struct {
	mu     sync.Mutex
	events []jobs.AuditEvent
}

func (m *memAudit) Append(_ context.Context, e jobs.AuditEvent) error {
	m.mu.Lock()
	m.events = append(m.events, e)
	m.mu.Unlock()
	return nil
}
func (m *memAudit) List(context.Context, string, string, int) ([]jobs.AuditEvent, error) {
	return m.events, nil
}

type fakeTemporal struct {
	mu        sync.Mutex
	started   []temporalx.BackfillInput
	workflow  []string
	paused    []string
	resumed   []string
	cancelled []string
	runID     string
}

func (f *fakeTemporal) StartBackfill(_ context.Context, in temporalx.BackfillInput, workflowID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, in)
	f.workflow = append(f.workflow, workflowID)
	if f.runID == "" {
		f.runID = "temporal-run-1"
	}
	return f.runID, nil
}
func (f *fakeTemporal) SignalPause(_ context.Context, workflowID, runID string) error {
	f.mu.Lock()
	f.paused = append(f.paused, workflowID+"|"+runID)
	f.mu.Unlock()
	return nil
}
func (f *fakeTemporal) SignalResume(_ context.Context, workflowID, runID string) error {
	f.mu.Lock()
	f.resumed = append(f.resumed, workflowID+"|"+runID)
	f.mu.Unlock()
	return nil
}
func (f *fakeTemporal) SignalCancel(_ context.Context, workflowID, runID string) error {
	f.mu.Lock()
	f.cancelled = append(f.cancelled, workflowID+"|"+runID)
	f.mu.Unlock()
	return nil
}

func testServer(apiToken string) (*Server, *memConnRepo, *memJobRepo, *memRunRepo, *fakeTemporal, *memAudit) {
	conns := newMemConnRepo()
	jbs := newMemJobRepo()
	rns := newMemRunRepo()
	tmp := &fakeTemporal{}
	aud := &memAudit{}
	s := New(Deps{
		Jobs: jbs, Connections: conns, Runs: rns, Audit: aud, Temporal: tmp,
		ProjectID: "default", Actor: "test", APIToken: apiToken,
	})
	return s, conns, jbs, rns, tmp, aud
}

func doReq(t *testing.T, h http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func validJobCfg() jobs.JobConfig {
	c := jobs.DefaultJobConfig()
	c.Source.Kind = jobs.ConnectionKindMemory
	c.Source.Table = "customers"
	c.Source.KeyColumn = "id"
	c.Source.KeyType = connectors.KeyTypeInteger
	c.Destination.Kind = jobs.ConnectionKindMemory
	c.Destination.Table = "customers"
	c.WriteSemantics = jobs.WriteSemanticsAppend
	return c
}

func addMemConn(t *testing.T, h http.Handler, name, kind string, headers map[string]string) map[string]any {
	t.Helper()
	rec := doReq(t, h, "POST", "/v1/connections", map[string]any{"name": name, "kind": kind, "project_id": "default"}, headers)
	if rec.Code != 201 {
		t.Fatalf("add connection %s: %d %s", name, rec.Code, rec.Body.String())
	}
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

func TestCreateConnectionRejectsPlaintextSecrets(t *testing.T) {
	s, _, _, _, _, _ := testServer("")
	h := s.Handler()

	rec := doReq(t, h, "POST", "/v1/connections", map[string]any{
		"name": "src", "kind": "postgres", "secret_ref": "env://SOURCE_DB_DSN",
		"config_json": map[string]any{"host": "localhost"},
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("good connection rejected: %d %s", rec.Code, rec.Body.String())
	}

	rec = doReq(t, h, "POST", "/v1/connections", map[string]any{
		"name": "bad", "kind": "postgres", "secret_ref": "env://X", "config_json": map[string]any{"password": "hunter2"},
	}, nil)
	if rec.Code != 422 {
		t.Fatalf("plaintext secret accepted: %d %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("hunter2")) {
		t.Fatalf("secret echoed in error: %s", rec.Body.String())
	}

	rec = doReq(t, h, "POST", "/v1/connections", map[string]any{
		"name": "bad2", "kind": "postgres", "secret_ref": "hunter2-not-a-ref",
	}, nil)
	if rec.Code != 422 {
		t.Fatalf("plaintext secret_ref accepted: %d %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("hunter2")) {
		t.Fatalf("secret echoed: %s", rec.Body.String())
	}
}

func TestCreateJobValidation(t *testing.T) {
	s, _, _, _, _, _ := testServer("")
	h := s.Handler()

	addMemConn(t, h, "src", "memory", nil)
	addMemConn(t, h, "dst", "memory", nil)

	// invalid config
	rec := doReq(t, h, "POST", "/v1/jobs", map[string]any{
		"name": "x", "source_connection_name": "src", "destination_connection_name": "dst",
		"config": map[string]any{"batch_size": -5},
	}, nil)
	if rec.Code != 422 {
		t.Fatalf("invalid config accepted: %d %s", rec.Code, rec.Body.String())
	}

	// valid
	rec = doReq(t, h, "POST", "/v1/jobs", map[string]any{
		"name": "customer-backfill", "source_connection_name": "src", "destination_connection_name": "dst",
		"config": validJobCfg(),
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("valid job rejected: %d %s", rec.Code, rec.Body.String())
	}

	var created map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	if created["name"] != "customer-backfill" {
		t.Fatalf("name %v", created["name"])
	}

	// get
	id, _ := created["id"].(string)
	rec = doReq(t, h, "GET", "/v1/jobs/"+id, nil, nil)
	if rec.Code != 200 {
		t.Fatalf("get %d %s", rec.Code, rec.Body.String())
	}

	// missing connection
	rec = doReq(t, h, "POST", "/v1/jobs", map[string]any{
		"name": "x2", "source_connection_name": "nope", "destination_connection_name": "dst", "config": validJobCfg(),
	}, nil)
	if rec.Code != 422 {
		t.Fatalf("missing connection accepted: %d %s", rec.Code, rec.Body.String())
	}
}

func TestRunLifecycleAndSignals(t *testing.T) {
	s, _, _, rns, tmp, aud := testServer("")
	h := s.Handler()

	addMemConn(t, h, "src", "memory", nil)
	addMemConn(t, h, "dst", "memory", nil)

	rec := doReq(t, h, "POST", "/v1/jobs", map[string]any{
		"name": "customer-backfill", "source_connection_name": "src", "destination_connection_name": "dst", "config": validJobCfg(),
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("job %d %s", rec.Code, rec.Body.String())
	}

	rec = doReq(t, h, "POST", "/v1/jobs/customer-backfill/runs", nil, map[string]string{"X-Actor": "kamsy"})
	if rec.Code != 201 {
		t.Fatalf("create run %d %s", rec.Code, rec.Body.String())
	}

	var created struct {
		Run runs.Run `json:"run"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	run := created.Run
	if run.ID == "" || run.TemporalWorkflowID == "" {
		t.Fatalf("run ids %+v", run)
	}
	if run.Status != runs.StatusCreated {
		t.Fatalf("status %q", run.Status)
	}
	if run.CreatedBy != "kamsy" {
		t.Fatalf("actor %q", run.CreatedBy)
	}

	// Temporal started with immutable snapshot + secret references only.
	if len(tmp.started) != 1 {
		t.Fatalf("temporal started %d", len(tmp.started))
	}
	in := tmp.started[0]
	if in.RunID != run.ID {
		t.Fatalf("run id %q vs %q", in.RunID, run.ID)
	}
	if in.ConfigSnapshot.BatchSize == 0 {
		t.Fatal("config snapshot empty")
	}

	// Event run_created.
	events, _ := rns.ListRunEvents(context.Background(), run.ID, 10)
	if len(events) == 0 || events[0].EventType != runs.EventRunCreated {
		t.Fatalf("events %+v", events)
	}

	// Fetch run.
	rec = doReq(t, h, "GET", "/v1/runs/"+run.ID, nil, nil)
	if rec.Code != 200 {
		t.Fatalf("get run %d", rec.Code)
	}

	// Batches + events endpoints.
	rec = doReq(t, h, "GET", "/v1/runs/"+run.ID+"/batches", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("batches %d", rec.Code)
	}
	rec = doReq(t, h, "GET", "/v1/runs/"+run.ID+"/events", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("events %d", rec.Code)
	}

	// Signals.
	rec = doReq(t, h, "POST", "/v1/runs/"+run.ID+":pause", nil, nil)
	if rec.Code != 202 {
		t.Fatalf("pause %d %s", rec.Code, rec.Body.String())
	}
	rec = doReq(t, h, "POST", "/v1/runs/"+run.ID+":resume", nil, nil)
	if rec.Code != 202 {
		t.Fatalf("resume %d", rec.Code)
	}
	rec = doReq(t, h, "POST", "/v1/runs/"+run.ID+":cancel", nil, nil)
	if rec.Code != 202 {
		t.Fatalf("cancel %d", rec.Code)
	}

	if len(tmp.paused) != 1 || len(tmp.resumed) != 1 || len(tmp.cancelled) != 1 {
		t.Fatalf("signals %+v", tmp)
	}
	if !strings_contains(tmp.paused[0], run.TemporalWorkflowID) {
		t.Fatalf("pause target %q", tmp.paused[0])
	}

	// Audit recorded.
	if len(aud.events) == 0 {
		t.Fatal("no audit events")
	}
}

func TestAuthRequiredWhenTokenSet(t *testing.T) {
	s, _, _, _, _, _ := testServer("secret-token")
	h := s.Handler()

	rec := doReq(t, h, "GET", "/v1/jobs", nil, nil)
	if rec.Code != 401 {
		t.Fatalf("no auth accepted: %d", rec.Code)
	}

	rec = doReq(t, h, "GET", "/v1/jobs", nil, map[string]string{"Authorization": "Bearer wrong"})
	if rec.Code != 401 {
		t.Fatalf("wrong token accepted: %d", rec.Code)
	}

	rec = doReq(t, h, "GET", "/v1/jobs", nil, map[string]string{"Authorization": "Bearer secret-token"})
	if rec.Code != 200 {
		t.Fatalf("valid token rejected: %d %s", rec.Code, rec.Body.String())
	}

	// healthz public
	rec = doReq(t, h, "GET", "/healthz", nil, nil)
	if rec.Code != 200 {
		t.Fatalf("healthz %d", rec.Code)
	}
}

func TestProjectScoping(t *testing.T) {
	s, _, _, _, _, _ := testServer("tok")
	h := s.Handler()
	auth := map[string]string{"Authorization": "Bearer tok", "X-Project-ID": "other-project"}

	rec := doReq(t, h, "GET", "/v1/jobs?project_id=default", nil, auth)
	if rec.Code != 403 {
		t.Fatalf("cross-project read accepted: %d %s", rec.Code, rec.Body.String())
	}

	auth["X-Project-ID"] = "default"
	rec = doReq(t, h, "GET", "/v1/jobs?project_id=default", nil, auth)
	if rec.Code != 200 {
		t.Fatalf("own project rejected: %d", rec.Code)
	}
}

func TestScrubbedErrorsAndNotFound(t *testing.T) {
	s, _, _, _, _, _ := testServer("")
	h := s.Handler()

	rec := doReq(t, h, "GET", "/v1/runs/nope", nil, nil)
	if rec.Code != 404 {
		t.Fatalf("not found %d", rec.Code)
	}

	rec = doReq(t, h, "GET", "/v1/jobs/nope", nil, nil)
	if rec.Code != 404 {
		t.Fatalf("job not found %d", rec.Code)
	}

	rec = doReq(t, h, "POST", "/v1/connections", map[string]any{"name": "x", "kind": "postgres", "secret_ref": "x"}, nil)
	body := rec.Body.String()
	if !strings_contains(body, `"error"`) {
		t.Fatalf("error shape %s", body)
	}
}

func strings_contains(s, sub string) bool { return bytes.Contains([]byte(s), []byte(sub)) }
