package observability

import (
	"strings"
	"testing"
)

func TestRedactSecrets(t *testing.T) {
	inputs := []string{
		"password=hunter2 connecting",
		"PASSWORD: hunter2",
		"api_key=abc123",
		"token=xyz123",
		"secret=topsecret",
		"Authorization: Bearer abcdefgh123456",
		"bearer abcdefgh123456",
		"postgres://user:supersecret@host/db",
		"postgres://user:pass@db.example/reflow",
		"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFEMSgsaI",
		"<secret-redacted>",
		"password = \"quoted secret\"",
	}
	for _, in := range inputs {
		out := Redact(in)
		if strings.Contains(out, "hunter2") || strings.Contains(out, "abc123") || strings.Contains(out, "xyz123") ||
			strings.Contains(out, "topsecret") || strings.Contains(out, "supersecret") || strings.Contains(out, "abcdefgh123456") ||
			strings.Contains(out, "AKIA") || strings.Contains(out, "dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFEMSgsaI") ||
			strings.Contains(out, "quoted secret") || strings.Contains(out, ":pass@") {
			t.Fatalf("secret leaked.\nin:  %s\nout: %s", in, out)
		}
	}
}

func TestRedactPreservesBenignContent(t *testing.T) {
	in := "batch committed run_id=abc123 partition_id=partition-0 source_count=100"
	if out := Redact(in); out != in {
		t.Fatalf("benign content altered: %q", out)
	}
}

func TestScrub(t *testing.T) {
	in := map[string]any{
		"password": "x",
		"name":     "fine password=hunter2",
		"nested":   map[string]any{"token": "y", "ok": "z"},
		"number":   42,
	}
	out := Scrub(in)
	if out["password"] != "[REDACTED]" {
		t.Fatalf("password %v", out["password"])
	}
	if s, _ := out["name"].(string); strings.Contains(s, "hunter2") {
		t.Fatalf("name leaked: %q", s)
	}
	nested, _ := out["nested"].(map[string]any)
	if nested["token"] != "[REDACTED]" || nested["ok"] != "z" {
		t.Fatalf("nested %+v", nested)
	}
}

func TestSafeErrorTruncate(t *testing.T) {
	long := strings.Repeat("a", 10000)
	out := SafeError(errOf(long))
	if !strings.Contains(out, "truncated") {
		t.Fatal("not truncated")
	}
	if len(out) > 4300 {
		t.Fatalf("not truncated, len=%d", len(out))
	}
}

type errOf string

func (e errOf) Error() string { return string(e) }
