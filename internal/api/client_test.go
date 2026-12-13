package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewClientDefaults(t *testing.T) {
	c := NewClient("", "", "", "", 0)
	if c.BaseURL != "http://localhost:8080" {
		t.Fatalf("default base = %q", c.BaseURL)
	}
	if c.HTTP == nil || c.HTTP.Timeout != 30*time.Second {
		t.Fatalf("default timeout: %+v", c.HTTP)
	}
	c = NewClient("http://api.local:9000/", "tok", "alice", "p1", time.Second)
	if c.BaseURL != "http://api.local:9000" {
		t.Fatalf("trailing slash not trimmed: %q", c.BaseURL)
	}
}

func TestClientDoSendsHeadersAndDecodes(t *testing.T) {
	var gotAuth, gotActor, gotProject, gotReqID, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotActor = r.Header.Get("X-Actor")
		gotProject = r.Header.Get("X-Project-ID")
		gotReqID = r.Header.Get("X-Request-ID")
		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		gotBody = string(buf[:n])
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "secret-token", "alice", "proj-1", 5*time.Second)
	var out struct {
		OK bool `json:"ok"`
	}
	err := c.Do(context.Background(), "POST", "/v1/jobs", map[string]any{"name": "x"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if !out.OK {
		t.Fatal("response not decoded")
	}
	if gotAuth != "Bearer secret-token" || gotActor != "alice" || gotProject != "proj-1" {
		t.Fatalf("headers: auth=%q actor=%q project=%q", gotAuth, gotActor, gotProject)
	}
	if !strings.HasPrefix(gotReqID, "cli-") {
		t.Fatalf("request id = %q", gotReqID)
	}
	if !strings.Contains(gotBody, `"name":"x"`) {
		t.Fatalf("body = %q", gotBody)
	}
}

func TestClientDoSurfacesAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{"code": "validation", "message": "bad config"},
		})
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "", "", "", time.Second)
	err := c.Do(context.Background(), "POST", "/v1/jobs", nil, nil)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"422", "validation", "bad config"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err, want)
		}
	}
}

func TestClientDoOmitsEmptyHeaders(t *testing.T) {
	var auth, actor string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		actor = r.Header.Get("X-Actor")
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "", "", "", time.Second)
	if err := c.Do(context.Background(), "GET", "/v1/jobs", nil, nil); err != nil {
		t.Fatal(err)
	}
	if auth != "" || actor != "" {
		t.Fatalf("empty credentials sent: auth=%q actor=%q", auth, actor)
	}
}

func TestWithQueryAndTruncate(t *testing.T) {
	if got := WithQuery("/v1/jobs", map[string]string{"project_id": "p 1", "empty": ""}); got != "/v1/jobs?project_id=p+1" {
		t.Fatalf("WithQuery = %q", got)
	}
	if got := WithQuery("/v1/jobs?a=1", map[string]string{"b": "2"}); got != "/v1/jobs?a=1&b=2" {
		t.Fatalf("WithQuery append = %q", got)
	}
	if got := truncate("short", 2000); got != "short" {
		t.Fatalf("truncate short = %q", got)
	}
	long := strings.Repeat("x", 3000)
	if got := truncate(long, 10); len(got) != 13 || !strings.HasSuffix(got, "...") {
		t.Fatalf("truncate long len=%d", len(got))
	}
	if got := Q("a/b?c"); got != "a%2Fb%3Fc" {
		t.Fatalf("Q = %q", got)
	}
}
