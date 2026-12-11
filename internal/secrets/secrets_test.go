package secrets

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEnvSecret(t *testing.T) {
	t.Setenv("REFLOW_TEST_SECRET", "s3cr3t-value")
	v, err := EnvFileResolver{}.Resolve(t.Context(), "env://REFLOW_TEST_SECRET")
	if err != nil {
		t.Fatal(err)
	}
	if v != "s3cr3t-value" {
		t.Fatalf("value %q", v)
	}

	if _, err := (EnvFileResolver{}).Resolve(t.Context(), "env://REFLOW_TEST_UNSET_VAR"); err == nil {
		t.Fatal("unset env accepted")
	}
	if _, err := (EnvFileResolver{}).Resolve(t.Context(), "env://"); err == nil {
		t.Fatal("empty name accepted")
	}
}

func TestFileSecret(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "db-password")
	if err := os.WriteFile(path, []byte("hunter2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	v, err := EnvFileResolver{}.Resolve(t.Context(), "file://"+path)
	if err != nil {
		t.Fatal(err)
	}
	if v != "hunter2" {
		t.Fatalf("value %q (trailing newline should be trimmed)", v)
	}
}

func TestFileSecretRoots(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	p1 := filepath.Join(root, "a")
	p2 := filepath.Join(outside, "b")
	_ = os.WriteFile(p1, []byte("x"), 0o600)
	_ = os.WriteFile(p2, []byte("x"), 0o600)

	r := EnvFileResolver{AllowedFileRoots: []string{root}}
	if _, err := r.Resolve(t.Context(), "file://"+p1); err != nil {
		t.Fatalf("inside root rejected: %v", err)
	}
	if _, err := r.Resolve(t.Context(), "file://"+p2); err == nil {
		t.Fatal("outside root accepted")
	}
}

func TestUnsupportedScheme(t *testing.T) {
	if _, err := (EnvFileResolver{}).Resolve(t.Context(), "vault://secret/x"); err == nil {
		t.Fatal("vault accepted by base resolver")
	}
	// error must not echo full ref contents
}

func TestMapResolver(t *testing.T) {
	m := MapResolver{"env://X": "y"}
	v, err := m.Resolve(t.Context(), "env://X")
	if err != nil || v != "y" {
		t.Fatalf("map %q %v", v, err)
	}
}
