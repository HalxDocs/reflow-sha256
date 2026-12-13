package api

import (
	"encoding/json"
	"testing"

	"net/http"
)

func addPostgresConn(t *testing.T, h http.Handler, name, secretRef string) {
	t.Helper()
	rec := doReq(t, h, "POST", "/v1/connections", map[string]any{
		"name": name, "kind": "postgres", "secret_ref": secretRef,
		"config_json": map[string]any{"mode": "dsn"},
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("add postgres connection %s: %d %s", name, rec.Code, rec.Body.String())
	}
}

func TestCreateJobAcceptsPostgresDestination(t *testing.T) {
	s, _, _, _, _, _ := testServer("")
	h := s.Handler()

	addPostgresConn(t, h, "src", "env://SOURCE_DB_DSN")
	addPostgresConn(t, h, "dst", "env://DESTINATION_DB_DSN")

	rec := doReq(t, h, "POST", "/v1/jobs", map[string]any{
		"name":                        "pg-to-pg",
		"source_connection_name":      "src",
		"destination_connection_name": "dst",
		"config": map[string]any{
			"batch_size":      1000,
			"concurrency":     1,
			"max_attempts":    3,
			"write_semantics": "merge_upsert",
			"source": map[string]any{
				"kind": "postgres", "schema": "public", "table": "customers",
				"key_column": "id", "key_type": "integer",
			},
			"destination": map[string]any{
				"kind": "postgres", "schema": "public", "table": "customers_dest",
				"merge_keys": []string{"id"},
			},
		},
	}, nil)
	if rec.Code != 201 {
		t.Fatalf("postgres destination rejected: %d %s", rec.Code, rec.Body.String())
	}

	var created struct {
		Config struct {
			Destination struct {
				Kind string `json:"kind"`
			} `json:"destination"`
		} `json:"config"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Config.Destination.Kind != "postgres" {
		t.Fatalf("destination kind = %q", created.Config.Destination.Kind)
	}
}

func TestCreateConnectionRejectsRemovedSnowflakeKind(t *testing.T) {
	s, _, _, _, _, _ := testServer("")
	h := s.Handler()

	rec := doReq(t, h, "POST", "/v1/connections", map[string]any{
		"name": "warehouse", "kind": "snowflake", "secret_ref": "env://SNOWFLAKE_PASSWORD",
	}, nil)
	if rec.Code != 422 {
		t.Fatalf("removed kind accepted: %d %s", rec.Code, rec.Body.String())
	}
}
