// Package observability provides structured logging, secret scrubbing, metrics
// counters, and request correlation. Sensitive data (credentials, tokens,
// secret values, SQL parameter values, PII-looking payloads, connector error
// payloads containing secrets) must never reach logs. Redact at boundaries.
package observability

import (
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
)

// NewLogger returns a production JSON logger at level. Writes to w.
func NewLogger(w io.Writer, level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lvl})
	return slog.New(handler)
}

// --- Redaction ---------------------------------------------------------------

var redactionPatterns = []*regexp.Regexp{
	// key=value / key: value for sensitive keys
	regexp.MustCompile(`(?i)(password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|secret[_-]?key|private[_-]?key|session[_-]?token|auth|credential[s]?)\s*[=:]\s*("[^"]*"|'[^']*'|[^\s,;]+)`),
	// Authorization: Bearer xxx
	regexp.MustCompile(`(?i)(authorization\s*[:=]\s*)(bearer\s+)?[A-Za-z0-9\-._~+/=]+`),
	// Bearer xxx anywhere
	regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9\-._~+/=]+`),
	// URIs with userinfo password: scheme://user:pass@
	regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://[^/\s:@]+):[^@\s]+@`),
	// JWTs
	regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`),
	// AWS access key ids
	regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	// private key blocks
	regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----`),
}

// Redact scrubs sensitive-looking content from a string.
func Redact(s string) string {
	for _, re := range redactionPatterns {
		s = re.ReplaceAllStringFunc(s, func(m string) string {
			// Preserve key name + separator when matching key=value form.
			if i := strings.IndexAny(m, "=:"); i > 0 {
				key := m[:i]
				if reMatchSensitiveKey(key) {
					sep := m[i : i+1]
					return key + sep + "[REDACTED]"
				}
			}
			// userinfo form scheme://user:pass@ -> scheme://user:[REDACTED]@
			if at := strings.Index(m, "@"); at > 0 && strings.Contains(m, "://") {
				if colon := strings.Index(strings.SplitN(m, "://", 2)[1], ":"); colon >= 0 {
					prefix := strings.SplitN(m, "://", 2)[0] + "://" + strings.SplitN(strings.SplitN(m, "://", 2)[1], ":", 2)[0]
					return prefix + ":[REDACTED]@"
				}
			}
			if len(m) > 14 && strings.EqualFold(m[:7], "bearer ") {
				return m[:7] + "[REDACTED]"
			}
			if rest, ok := strings.CutPrefix(strings.ToLower(m), "authorization"); ok {
				_ = rest
			}
			return "[REDACTED]"
		})
	}
	return s
}

func reMatchSensitiveKey(key string) bool {
	norm := strings.ToLower(strings.TrimSpace(key))
	for _, k := range []string{"password", "passwd", "pwd", "secret", "token", "api_key", "apikey", "api-key",
		"access_key", "secret_key", "private_key", "session_token", "auth", "credential", "credentials"} {
		if strings.Contains(norm, k) {
			return true
		}
	}
	return false
}

// Truncate limits error/log sizes; connector payloads must not flood logs.
func Truncate(s string, max int) string {
	if max <= 0 {
		max = 4096
	}
	if len(s) <= max {
		return s
	}
	return s[:max] + "...[truncated]"
}

// SafeError returns a scrubbed, truncated error string safe for logs/events.
func SafeError(err error) string {
	if err == nil {
		return ""
	}
	return Truncate(Redact(err.Error()), 4096)
}

// sensitiveKeys are scrubbed from structured log fields / event payloads.
var sensitiveKeys = map[string]bool{
	"password": true, "passwd": true, "pwd": true, "secret": true,
	"secret_ref_value": true, "token": true, "access_token": true, "refresh_token": true,
	"api_key": true, "apikey": true, "access_key": true, "secret_key": true,
	"private_key": true, "credentials": true, "credential": true,
	"authorization": true, "auth": true, "dsn": true, "connection_string": true,
}

// Scrub returns a copy of m with sensitive values replaced.
func Scrub(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if sensitiveKeys[strings.ToLower(k)] {
			out[k] = "[REDACTED]"
			continue
		}
		switch t := v.(type) {
		case string:
			out[k] = Redact(t)
		case map[string]any:
			out[k] = Scrub(t)
		default:
			out[k] = v
		}
	}
	return out
}

// --- Metrics ------------------------------------------------------------------

// Registry is a tiny thread-safe counter registry rendering Prometheus text.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*atomic.Int64
	gauges   map[string]*atomic.Int64
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{counters: map[string]*atomic.Int64{}, gauges: map[string]*atomic.Int64{}}
}

// Inc increments a named counter by n.
func (r *Registry) Inc(name string, n int64) {
	r.mu.Lock()
	c, ok := r.counters[name]
	if !ok {
		c = &atomic.Int64{}
		r.counters[name] = c
	}
	r.mu.Unlock()
	c.Add(n)
}

// SetGauge sets a named gauge.
func (r *Registry) SetGauge(name string, v int64) {
	r.mu.Lock()
	g, ok := r.gauges[name]
	if !ok {
		g = &atomic.Int64{}
		r.gauges[name] = g
	}
	r.mu.Unlock()
	g.Store(v)
}

func sanitizeMetricName(s string) string {
	var b strings.Builder
	for i, c := range s {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (c >= '0' && c <= '9' && i > 0) {
			b.WriteRune(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// RenderPrometheus emits metrics in Prometheus exposition format.
func (r *Registry) RenderPrometheus() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	for name, c := range r.counters {
		fmt.Fprintf(&b, "# TYPE %s counter\n%s %d\n", sanitizeMetricName(name), sanitizeMetricName(name), c.Load())
	}
	for name, g := range r.gauges {
		fmt.Fprintf(&b, "# TYPE %s gauge\n%s %d\n", sanitizeMetricName(name), sanitizeMetricName(name), g.Load())
	}
	return b.String()
}

// Metric names emitted by Reflow.
const (
	MetricRecordsRead      = "reflow_records_read_total"
	MetricRecordsWritten   = "reflow_records_written_total"
	MetricBatchesCommitted = "reflow_batches_completed_total"
	MetricBatchesFailed    = "reflow_batches_failed_total"
	MetricRetries          = "reflow_retries_total"
	MetricThroughput       = "reflow_throughput_records_per_second"
	MetricLag              = "reflow_lag"
	MetricActiveWorkers    = "reflow_active_workers"
	MetricConnectorLatency = "reflow_connector_latency_ms"
	MetricRunsStarted      = "reflow_runs_started_total"
	MetricRunsCompleted    = "reflow_runs_completed_total"
	MetricRunsFailed       = "reflow_runs_failed_total"
)
