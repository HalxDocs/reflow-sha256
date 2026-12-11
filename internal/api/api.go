// Package api exposes Reflow's HTTP API. See api/openapi.yaml.
//
// Security baseline: optional bearer auth; project-level authorization;
// secrets are references only; no credentials in requests' stored config;
// error messages are scrubbed; request IDs; structured logs; rate limiting;
// bounded bodies; safe shutdown. Server-side authorization holds even when a
// client hides unavailable commands.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/HalxDocs/reflow/internal/auth"
	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
	"github.com/HalxDocs/reflow/internal/observability"
	"github.com/HalxDocs/reflow/internal/runs"
	temporalx "github.com/HalxDocs/reflow/internal/temporal"
)

// TemporalClient is the run-control surface the API needs.
type TemporalClient interface {
	StartBackfill(ctx context.Context, in temporalx.BackfillInput, workflowID string) (string, error)
	SignalPause(ctx context.Context, workflowID, runID string) error
	SignalResume(ctx context.Context, workflowID, runID string) error
	SignalCancel(ctx context.Context, workflowID, runID string) error
}

// Deps are injected collaborators.
type Deps struct {
	Jobs        jobs.Repository
	Connections jobs.ConnectionRepository
	Runs        runs.Repository
	Audit       jobs.AuditRepository
	Checkpoints checkpoint.Store
	Temporal    TemporalClient
	Secrets     interface {
		Resolve(ctx context.Context, ref string) (string, error)
	}
	Metrics *observability.Registry
	Logger  *slog.Logger

	APIToken  string
	ProjectID string
	Actor     string

	// ReadyCheck verifies backing services (e.g. Postgres ping).
	ReadyCheck func(ctx context.Context) error

	// RateLimitPerSecond per IP; 0 disables. MaxBodyBytes default 1 MiB.
	RateLimitPerSecond float64
	MaxBodyBytes       int64

	// Version info.
	Version string
}

// Server is the HTTP API server.
type Server struct {
	d      Deps
	mux    *http.ServeMux
	limit  *rateLimiter
	logger *slog.Logger
}

// New constructs a server.
func New(d Deps) *Server {
	if d.ProjectID == "" {
		d.ProjectID = "default"
	}
	if d.Actor == "" {
		d.Actor = "local-dev"
	}
	if d.MaxBodyBytes == 0 {
		d.MaxBodyBytes = 1 << 20
	}
	if d.Metrics == nil {
		d.Metrics = observability.NewRegistry()
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	s := &Server{d: d, mux: http.NewServeMux(), logger: d.Logger, limit: newRateLimiter(d.RateLimitPerSecond)}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]any{"ok": true}) })
	s.mux.HandleFunc("GET /readyz", s.readyz)
	s.mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, s.d.Metrics.RenderPrometheus())
	})
	s.mux.HandleFunc("GET /version", func(w http.ResponseWriter, _ *http.Request) {
		v := s.d.Version
		if v == "" {
			v = "dev"
		}
		writeJSON(w, 200, map[string]string{"version": v})
	})
	s.mux.HandleFunc("POST /v1/connections", s.wrap(s.createConnection))
	s.mux.HandleFunc("GET /v1/connections", s.wrap(s.listConnections))
	s.mux.HandleFunc("GET /v1/connections/{id}", s.wrap(s.getConnection))
	s.mux.HandleFunc("/v1/", s.wrap(s.routeV1)) // custom verbs + dispatch
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if s.d.ReadyCheck != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := s.d.ReadyCheck(ctx); err != nil {
			writeError(w, r, http.StatusServiceUnavailable, "not_ready", observability.SafeError(err))
			return
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

// Handler returns the root handler with middleware.
func (s *Server) Handler() http.Handler { return s.recoverer(s.requestID(s.logging(s.auth(s.mux)))) }

func (s *Server) wrap(next http.HandlerFunc) http.HandlerFunc { return next }

// --- middleware ---------------------------------------------------------------

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("panic recovered", "request_id", auth.RequestID(r.Context()), "panic", fmt.Sprint(rec))
				writeError(w, r, http.StatusInternalServerError, "internal", "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", id)
		ctx := auth.WithRequestID(r.Context(), id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rw, r)
		// Never log bodies; query strings are scrubbed.
		s.logger.Info("http_request",
			"request_id", auth.RequestID(r.Context()),
			"method", r.Method,
			"path", r.URL.Path,
			"query", observability.Redact(r.URL.RawQuery),
			"status", rw.status,
			"duration_ms", time.Since(start).Milliseconds(),
			"remote_ip", clientIP(r),
			"actor", auth.Actor(r.Context()),
		)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) { s.status = code; s.ResponseWriter.WriteHeader(code) }

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Public health endpoints.
		switch r.URL.Path {
		case "/healthz", "/readyz", "/version":
			next.ServeHTTP(w, r)
			return
		}
		// Rate limit per client IP.
		if s.limit != nil && !s.limit.allow(clientIP(r)) {
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many requests")
			return
		}

		actor := s.d.Actor
		authenticated := s.d.APIToken == ""
		if s.d.APIToken != "" {
			hdr := r.Header.Get("Authorization")
			token, _ := strings.CutPrefix(hdr, "Bearer ")
			token = strings.TrimSpace(token)
			if subtle.ConstantTimeCompare([]byte(token), []byte(s.d.APIToken)) == 1 {
				authenticated = true
			}
		}
		if !authenticated {
			w.Header().Set("WWW-Authenticate", `Bearer realm="reflow"`)
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token")
			return
		}
		if hdrActor := strings.TrimSpace(r.Header.Get("X-Actor")); hdrActor != "" {
			actor = observability.Redact(hdrActor)
			if len(actor) > 200 {
				actor = actor[:200]
			}
		}
		ctx := auth.WithActor(r.Context(), actor)
		// Project scoping header; server checks per-resource project_id.
		var projects []string
		if p := strings.TrimSpace(r.Header.Get("X-Project-ID")); p != "" {
			projects = []string{p}
		}
		ctx = auth.WithProjects(ctx, projects)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if first, _, ok := strings.Cut(xff, ","); ok {
			return strings.TrimSpace(first)
		}
		return strings.TrimSpace(xff)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// rateLimiter is a simple per-key token bucket.
type rateLimiter struct {
	mu   sync.Mutex
	rate float64
	last map[string]time.Time
	tok  map[string]float64
}

func newRateLimiter(perSecond float64) *rateLimiter {
	return &rateLimiter{rate: perSecond, last: map[string]time.Time{}, tok: map[string]float64{}}
}

func (l *rateLimiter) allow(key string) bool {
	if l == nil || l.rate <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	tokens := l.tok[key]
	if last, ok := l.last[key]; ok {
		tokens += now.Sub(last).Seconds() * l.rate
		if tokens > l.rate {
			tokens = l.rate
		}
	} else {
		tokens = l.rate
	}
	l.last[key] = now
	if tokens < 1 {
		l.tok[key] = tokens
		return false
	}
	l.tok[key] = tokens - 1
	return true
}

// --- JSON helpers ---------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// APIError is a scrubbed error response.
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": APIError{
		Code:      code,
		Message:   observability.Truncate(observability.Redact(message), 2048),
		RequestID: auth.RequestID(r.Context()),
	}})
}

func (s *Server) readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.d.MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_json", "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func notFound(w http.ResponseWriter, r *http.Request, what string) {
	writeError(w, r, http.StatusNotFound, "not_found", what+" not found")
}

func isNotFound(err error) bool { return errors.Is(err, connectors.ErrNotFound) }

func actorOf(r *http.Request) string { return auth.Actor(r.Context()) }

func (s *Server) projectID(w http.ResponseWriter, r *http.Request, requested string) (string, bool) {
	pid := strings.TrimSpace(requested)
	if pid == "" {
		pid = s.d.ProjectID
	}
	if !auth.CanAccessProject(r.Context(), pid) {
		writeError(w, r, http.StatusForbidden, "forbidden", "no access to project")
		return "", false
	}
	return pid, true
}

func (s *Server) audit(ctx context.Context, r *http.Request, action, resourceType, resourceID, projectID string, meta map[string]any) {
	if s.d.Audit == nil {
		return
	}
	_ = s.d.Audit.Append(ctx, jobs.AuditEvent{
		Actor:        actorOf(r),
		Action:       action,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		ProjectID:    projectID,
		Metadata:     observability.Scrub(meta),
		OccurredAt:   time.Now().UTC(),
	})
}
