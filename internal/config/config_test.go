package config

import (
	"strings"
	"testing"
)

func setEnv(t *testing.T, kv map[string]string) {
	t.Helper()
	for k, v := range kv {
		t.Setenv(k, v)
	}
}

func TestLoadDefaults(t *testing.T) {
	// The process running the tests may have real values; clear them.
	for _, k := range []string{
		"REFLOW_ENV", "REFLOW_LOG_LEVEL", "REFLOW_DATABASE_URL", "DATABASE_URL",
		"REFLOW_TEMPORAL_HOST_PORT", "TEMPORAL_HOST_PORT", "REFLOW_API_TOKEN",
	} {
		t.Setenv(k, "")
	}
	cfg := Load()
	if cfg.Env != "development" || cfg.LogLevel != "info" {
		t.Fatalf("defaults: env=%q level=%q", cfg.Env, cfg.LogLevel)
	}
	if cfg.TemporalHostPort != "localhost:7233" || cfg.TemporalTaskQueue != "reflow" {
		t.Fatalf("temporal defaults: %+v", cfg)
	}
	if cfg.ProjectID != "default" || cfg.DefaultActor != "local-dev" {
		t.Fatalf("project defaults: %+v", cfg)
	}
	if !cfg.AutoMigrate {
		t.Fatal("auto migrate should default on")
	}
}

func TestLoadReadsEnvironment(t *testing.T) {
	setEnv(t, map[string]string{
		"REFLOW_ENV":                 "production",
		"REFLOW_LOG_LEVEL":           "debug",
		"REFLOW_DATABASE_URL":        "postgres://u:p@db/reflow?sslmode=require",
		"REFLOW_TEMPORAL_HOST_PORT":  "temporal:7233",
		"REFLOW_TEMPORAL_NAMESPACE":  "prod",
		"REFLOW_TEMPORAL_TASK_QUEUE": "prod-queue",
		"REFLOW_API_ADDR":            ":9443",
		"REFLOW_API_TOKEN":           "token-value",
		"REFLOW_PROJECT_ID":          "proj-1",
		"REFLOW_PROJECT_NAME":        "Project One",
		"REFLOW_ACTOR":               "ci",
		"REFLOW_AUTO_MIGRATE":        "false",
		"REFLOW_SECRET_FILE_ROOTS":   " /run/secrets , /etc/reflow/secrets ",
	})
	cfg := Load()
	if cfg.DatabaseURL != "postgres://u:p@db/reflow?sslmode=require" {
		t.Fatalf("database: %q", cfg.DatabaseURL)
	}
	if cfg.TemporalNamespace != "prod" || cfg.TemporalTaskQueue != "prod-queue" {
		t.Fatalf("temporal: %+v", cfg)
	}
	if cfg.APIToken != "token-value" || cfg.AutoMigrate {
		t.Fatalf("api token/auto migrate: %+v", cfg)
	}
	if len(cfg.SecretFileRoots) != 2 || cfg.SecretFileRoots[0] != "/run/secrets" {
		t.Fatalf("secret roots: %#v", cfg.SecretFileRoots)
	}
}

func TestValidateRequiresDatabaseURL(t *testing.T) {
	cfg := Config{ProjectID: "default", Env: "development"}
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v", err)
	}
}

func TestValidateProductionRequiresTokenAndTLS(t *testing.T) {
	cfg := Config{
		Env:         "production",
		ProjectID:   "default",
		DatabaseURL: "postgres://u:p@db/reflow?sslmode=disable",
	}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected production validation error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "REFLOW_API_TOKEN") || !strings.Contains(msg, "sslmode") {
		t.Fatalf("err = %v", msg)
	}
}

func TestValidateProductionAcceptsTLS(t *testing.T) {
	cfg := Config{
		Env:         "production",
		ProjectID:   "default",
		DatabaseURL: "postgres://u:p@db/reflow?sslmode=verify-full",
		APIToken:    "secret",
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSafeSummaryDoesNotLeakSecrets(t *testing.T) {
	cfg := Config{
		DatabaseURL: "postgres://user:supersecret@db/reflow?sslmode=require",
		APIToken:    "api-supersecret",
		ProjectID:   "default",
	}
	got := cfg.SafeSummary()
	for k, v := range got {
		s, ok := v.(string)
		if !ok {
			continue
		}
		if strings.Contains(s, "supersecret") {
			t.Fatalf("summary leaked secret in %q: %q", k, s)
		}
	}
	if got["database_configured"] != true || got["api_token_configured"] != true {
		t.Fatalf("summary flags: %+v", got)
	}
}
