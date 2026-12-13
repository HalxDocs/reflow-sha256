package temporal

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
)

// fakeResolver returns fixed values per ref and fails for refs in failRefs.
type fakeResolver struct {
	values   map[string]string
	failRefs map[string]bool
}

func (f fakeResolver) Resolve(_ context.Context, ref string) (string, error) {
	if f.failRefs[ref] {
		return "", errors.New("resolver boom")
	}
	if v, ok := f.values[ref]; ok {
		return v, nil
	}
	return "", errors.New("unknown ref")
}

func TestConfigValueHelpers(t *testing.T) {
	if got := stringVal(nil, "host"); got != "" {
		t.Fatalf("stringVal(nil) = %q", got)
	}
	m := map[string]any{"host": "db.local", "port": 5433, "n": int64(7), "f": float64(9.9), "s": "42", "bad": "x"}
	if got := stringVal(m, "host"); got != "db.local" {
		t.Fatalf("string = %q", got)
	}
	if got := stringVal(m, "missing"); got != "" {
		t.Fatalf("missing = %q", got)
	}
	if got := stringVal(m, "port"); got != "" {
		t.Fatalf("non-string value = %q", got)
	}
	for key, want := range map[string]int{"port": 5433, "n": 7, "f": 9, "s": 42} {
		if got := intVal(m, key, 1); got != want {
			t.Fatalf("intVal(%s) = %d, want %d", key, got, want)
		}
	}
	if got := intVal(m, "bad", 5); got != 5 {
		t.Fatalf("unparseable = %d, want default 5", got)
	}
	if got := intVal(nil, "port", 5432); got != 5432 {
		t.Fatalf("nil map = %d, want default", got)
	}
}

func TestReadSpecFromConfigDefaults(t *testing.T) {
	cfg := jobs.JobConfig{Source: jobs.SourceConfig{Table: "customers"}}
	spec := ReadSpecFromConfig(cfg, ConnectionSnapshot{Config: map[string]any{"schema": "app"}})
	if spec.Schema != "app" || spec.KeyColumn != "id" || spec.KeyType != connectors.KeyTypeInteger || spec.BatchSize != 1000 {
		t.Fatalf("defaults: %+v", spec)
	}
}

func TestReadSpecFromConfigJobWinsOverConnection(t *testing.T) {
	start := "10"
	cfg := jobs.JobConfig{
		BatchSize: 25,
		Source: jobs.SourceConfig{
			Schema: "public", Table: "customers", KeyColumn: "email",
			KeyType: connectors.KeyTypeText, Columns: []string{"id"},
			StartKey: &start,
		},
	}
	spec := ReadSpecFromConfig(cfg, ConnectionSnapshot{Config: map[string]any{"schema": "ignored"}})
	if spec.Schema != "public" || spec.KeyColumn != "email" || spec.KeyType != connectors.KeyTypeText || spec.BatchSize != 25 {
		t.Fatalf("job values: %+v", spec)
	}
	if spec.StartKey == nil || *spec.StartKey != "10" || len(spec.Columns) != 1 {
		t.Fatalf("range/columns: %+v", spec)
	}
}

func writeCfgFixture() jobs.JobConfig {
	return jobs.JobConfig{
		WriteSemantics: jobs.WriteSemanticsReplacePartition,
		Source:         jobs.SourceConfig{Columns: []string{"id", "name"}},
		Destination: jobs.DestinationConfig{
			Table: "customers_dest", MergeKeys: []string{"id"}, PartitionColumn: "period",
		},
	}
}

func TestWriteSpecFromConfigDefaults(t *testing.T) {
	cfg := writeCfgFixture()
	cfg.WriteSemantics = ""
	cfg.Destination.PartitionColumn = ""
	spec := WriteSpecFromConfig(cfg, ConnectionSnapshot{Config: map[string]any{
		"schema": "dest", "database": "warehouse",
	}})
	if spec.Schema != "dest" || spec.Database != "warehouse" || spec.StagingSchema != "dest" {
		t.Fatalf("connection fallbacks: %+v", spec)
	}
	if spec.WriteSemantics != jobs.WriteSemanticsMergeUpsert {
		t.Fatalf("default semantics = %q", spec.WriteSemantics)
	}
}

func TestWriteSpecFromConfigJobWins(t *testing.T) {
	cfg := writeCfgFixture()
	cfg.Destination.Schema = "staging"
	spec := WriteSpecFromConfig(cfg, ConnectionSnapshot{Config: map[string]any{
		"schema": "ignored", "database": "ignored",
	}})
	if spec.Schema != "staging" || spec.StagingSchema != "staging" {
		t.Fatalf("job schema: %+v", spec)
	}
	if spec.WriteSemantics != jobs.WriteSemanticsReplacePartition || spec.PartitionColumn != "period" {
		t.Fatalf("partition fields: %+v", spec)
	}
	if len(spec.Columns) != 2 || len(spec.MergeKeys) != 1 {
		t.Fatalf("columns/keys: %+v", spec)
	}
}

func TestBuildPostgresDSNModeDSN(t *testing.T) {
	sec := fakeResolver{values: map[string]string{"env://DEST_DSN": "postgres://u:p@h:5432/db?sslmode=require"}}
	conn := ConnectionSnapshot{ID: "c1", Kind: "postgres", SecretRef: "env://DEST_DSN"}
	dsn, err := BuildPostgresDSN(context.Background(), conn, sec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dsn, "sslmode=require") {
		t.Fatalf("dsn = %q", dsn)
	}
}

func TestBuildPostgresDSNModeDSNErrors(t *testing.T) {
	ctx := context.Background()
	// No secret_ref.
	if _, err := BuildPostgresDSN(ctx, ConnectionSnapshot{ID: "c1"}, fakeResolver{}); err == nil {
		t.Fatal("expected error without secret_ref")
	}
	// Resolver not configured.
	if _, err := BuildPostgresDSN(ctx, ConnectionSnapshot{ID: "c1", SecretRef: "env://X"}, nil); err == nil {
		t.Fatal("expected error without resolver")
	}
	// Resolver failure.
	sec := fakeResolver{failRefs: map[string]bool{"env://X": true}}
	if _, err := BuildPostgresDSN(ctx, ConnectionSnapshot{ID: "c1", SecretRef: "env://X"}, sec); err == nil ||
		!strings.Contains(err.Error(), "resolver boom") {
		t.Fatalf("resolver error = %v", err)
	}
}

func TestBuildPostgresDSNModeFieldsEscapesPassword(t *testing.T) {
	t.Setenv("PGUSER", "")
	sec := fakeResolver{values: map[string]string{"env://PW": "p@ss:word/with?chars"}}
	conn := ConnectionSnapshot{
		ID: "c1", Kind: "postgres", SecretRef: "env://PW",
		Config: map[string]any{
			"mode": "fields", "host": "db.internal", "port": float64(6432),
			"user": "reflow", "database": "appdb", "sslmode": "require",
		},
	}
	dsn, err := BuildPostgresDSN(context.Background(), conn, sec)
	if err != nil {
		t.Fatal(err)
	}
	// url.UserPassword escapes reserved characters; raw password must not appear.
	if strings.Contains(dsn, "p@ss:word") {
		t.Fatalf("password not escaped in %q", dsn)
	}
	for _, want := range []string{"postgres://reflow:", "@db.internal:6432/appdb", "sslmode=require"} {
		if !strings.Contains(dsn, want) {
			t.Fatalf("dsn %q missing %q", dsn, want)
		}
	}
}

func TestBuildPostgresDSNModeFieldsWithoutSecretRef(t *testing.T) {
	conn := ConnectionSnapshot{
		ID: "c1", Kind: "postgres",
		Config: map[string]any{"host": "h", "user": "u", "database": "d"},
	}
	dsn, err := BuildPostgresDSN(context.Background(), conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dsn, "postgres://u@h:5432/d") || !strings.Contains(dsn, "sslmode=prefer") {
		t.Fatalf("dsn = %q", dsn)
	}
}

func TestDefaultDestinationFactoryRouting(t *testing.T) {
	ctx := context.Background()
	f := DefaultDestinationFactory(nil)

	// Memory is supported without secrets.
	_, err := f(ctx, ConnectionSnapshot{ID: "m", Kind: jobs.ConnectionKindMemory},
		connectors.WriteSpec{WriteSemantics: jobs.WriteSemanticsAppend})
	if err != nil {
		t.Fatalf("memory destination: %v", err)
	}

	// Unknown kinds are non-retryable configuration errors.
	_, err = f(ctx, ConnectionSnapshot{ID: "x", Kind: "clickhouse"}, connectors.WriteSpec{})
	if err == nil || !strings.Contains(err.Error(), "clickhouse") {
		t.Fatalf("unknown kind err = %v", err)
	}
}

func TestDefaultSourceFactoryRejectsUnknownKind(t *testing.T) {
	f := DefaultSourceFactory(nil)
	_, err := f(context.Background(), ConnectionSnapshot{ID: "x", Kind: "dynamodb"}, connectors.ReadSpec{})
	if err == nil || !strings.Contains(err.Error(), "dynamodb") {
		t.Fatalf("unknown kind err = %v", err)
	}
}

func TestConnSnapshotToJobs(t *testing.T) {
	in := ConnectionSnapshot{ID: "1", Kind: "postgres", SecretRef: "env://P", Config: map[string]any{"host": "h"}}
	out := connSnapshotToJobs(in)
	if out.ID != "1" || out.Kind != "postgres" || out.SecretRef != "env://P" || out.Config["host"] != "h" {
		t.Fatalf("snapshot = %+v", out)
	}
}
