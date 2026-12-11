// Package jobs defines job + connection domain types, validation, and
// repository contracts. No vendor types leak in here.
package jobs

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/HalxDocs/reflow/internal/connectors"
)

// Connection kinds supported. v1 ships PostgreSQL source + Snowflake
// destination; "memory" exists for tests + local demos.
const (
	ConnectionKindPostgres  = "postgres"
	ConnectionKindSnowflake = "snowflake"
	ConnectionKindDynamoDB  = "dynamodb" // reserved; connector not implemented in v1
	ConnectionKindMemory    = "memory"   // test/demo
)

// Connection holds non-secret connection metadata. Credentials live in a
// secret manager; SecretRef is a reference, never plaintext.
type Connection struct {
	ID        string         `json:"id"`
	ProjectID string         `json:"project_id"`
	Name      string         `json:"name"`
	Kind      string         `json:"kind"`
	SecretRef string         `json:"secret_ref"`
	Config    map[string]any `json:"config_json,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
	CreatedBy string         `json:"created_by,omitempty"`
}

// Job is a reusable backfill definition.
type Job struct {
	ID                      string    `json:"id"`
	ProjectID               string    `json:"project_id"`
	Name                    string    `json:"name"`
	SourceConnectionID      string    `json:"source_connection_id"`
	DestinationConnectionID string    `json:"destination_connection_id"`
	Config                  JobConfig `json:"config"`
	Version                 int       `json:"version"`
	CreatedAt               time.Time `json:"created_at"`
	UpdatedAt               time.Time `json:"updated_at"`
	CreatedBy               string    `json:"created_by,omitempty"`
}

// Write semantics.
const (
	WriteSemanticsAppend           = "append"
	WriteSemanticsMergeUpsert      = "merge_upsert"
	WriteSemanticsReplacePartition = "replace_partition"
)

// Consistency models.
const (
	ConsistencySnapshot       = "snapshot"
	ConsistencyHighWaterMark  = "high_water_mark"
	ConsistencyImmutableRange = "immutable_range"
)

// JobConfig is the per-job configuration. It is snapshotted per run.
type JobConfig struct {
	Source             SourceConfig      `json:"source"`
	Destination        DestinationConfig `json:"destination"`
	BatchSize          int               `json:"batch_size"`
	Concurrency        int               `json:"concurrency"`
	CheckpointStrategy string            `json:"checkpoint_strategy"`
	WriteSemantics     string            `json:"write_semantics"`
	ConsistencyModel   string            `json:"consistency_model"`
	RateLimitPerSec    float64           `json:"rate_limit_per_second"`
	MaxAttempts        int               `json:"max_attempts"`
}

// SourceConfig describes a bounded source read. v1 source kind: postgres.
type SourceConfig struct {
	Kind      string             `json:"kind"`
	Schema    string             `json:"schema,omitempty"`
	Table     string             `json:"table"`
	KeyColumn string             `json:"key_column"`
	KeyType   connectors.KeyType `json:"key_type"`
	Columns   []string           `json:"columns,omitempty"`
	StartKey  *string            `json:"start_key,omitempty"`
	EndKey    *string            `json:"end_key,omitempty"`
}

// DestinationConfig describes the destination. v1 destination kind: snowflake.
type DestinationConfig struct {
	Kind            string   `json:"kind"`
	Database        string   `json:"database,omitempty"`
	Schema          string   `json:"schema,omitempty"`
	Table           string   `json:"table"`
	StagingSchema   string   `json:"staging_schema,omitempty"`
	MergeKeys       []string `json:"merge_keys,omitempty"`
	PartitionColumn string   `json:"partition_column,omitempty"`
}

// DefaultJobConfig returns conservative production-safe defaults.
func DefaultJobConfig() JobConfig {
	return JobConfig{
		Source: SourceConfig{
			Kind:      ConnectionKindPostgres,
			KeyType:   connectors.KeyTypeInteger,
			KeyColumn: "id",
		},
		Destination:        DestinationConfig{Kind: ConnectionKindSnowflake},
		BatchSize:          1000,
		Concurrency:        1,
		CheckpointStrategy: "keyset",
		WriteSemantics:     WriteSemanticsMergeUpsert,
		ConsistencyModel:   ConsistencyImmutableRange,
		MaxAttempts:        5,
	}
}

// identRe is a safe SQL identifier (unquoted single-part). Connectors quote
// it safely; we reject anything else rather than risk injection.
var identRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// ValidateIdentifier checks a single SQL identifier part.
func ValidateIdentifier(field, value string, required bool) error {
	if value == "" {
		if required {
			return fmt.Errorf("%s is required", field)
		}
		return nil
	}
	if !identRe.MatchString(value) {
		return fmt.Errorf("%s %q is not a safe identifier (letters, digits, underscore; must not start with a digit)", field, value)
	}
	return nil
}

// Validate checks configuration invariants. It never checks credentials.
func (c JobConfig) Validate() error {
	var errs []string

	if c.BatchSize < 1 || c.BatchSize > 1_000_000 {
		errs = append(errs, "batch_size must be between 1 and 1000000")
	}
	if c.Concurrency < 1 || c.Concurrency > 1000 {
		errs = append(errs, "concurrency must be between 1 and 1000")
	}
	if c.MaxAttempts < 1 || c.MaxAttempts > 100 {
		errs = append(errs, "max_attempts must be between 1 and 100")
	}
	if c.RateLimitPerSec < 0 {
		errs = append(errs, "rate_limit_per_second must be >= 0")
	}
	switch c.CheckpointStrategy {
	case "", "keyset", "keyset_checkpoint", "partition_checkpoint":
	default:
		errs = append(errs, fmt.Sprintf("unsupported checkpoint_strategy %q", c.CheckpointStrategy))
	}
	switch c.WriteSemantics {
	case WriteSemanticsAppend, WriteSemanticsMergeUpsert, WriteSemanticsReplacePartition:
	default:
		errs = append(errs, fmt.Sprintf("unsupported write_semantics %q (want append|merge_upsert|replace_partition)", c.WriteSemantics))
	}
	switch c.ConsistencyModel {
	case "", ConsistencySnapshot, ConsistencyHighWaterMark, ConsistencyImmutableRange:
	default:
		errs = append(errs, fmt.Sprintf("unsupported consistency_model %q", c.ConsistencyModel))
	}

	// Source
	src := c.Source
	if src.Kind == "" {
		src.Kind = ConnectionKindPostgres
	}
	if src.Kind != ConnectionKindPostgres && src.Kind != ConnectionKindMemory {
		errs = append(errs, fmt.Sprintf("unsupported source kind %q (v1: postgres)", src.Kind))
	}
	if err := ValidateIdentifier("source.schema", src.Schema, false); err != nil {
		errs = append(errs, err.Error())
	}
	if err := ValidateIdentifier("source.table", src.Table, true); err != nil {
		errs = append(errs, err.Error())
	}
	if err := ValidateIdentifier("source.key_column", src.KeyColumn, true); err != nil {
		errs = append(errs, err.Error())
	}
	if src.KeyType != "" && !src.KeyType.Valid() {
		errs = append(errs, fmt.Sprintf("source.key_type %q unsupported (integer|text)", src.KeyType))
	}
	for i, col := range src.Columns {
		if err := ValidateIdentifier(fmt.Sprintf("source.columns[%d]", i), col, true); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if src.StartKey != nil && src.KeyType == connectors.KeyTypeInteger {
		if _, err := parseInt(*src.StartKey); err != nil {
			errs = append(errs, fmt.Sprintf("source.start_key %q is not an integer", *src.StartKey))
		}
	}
	if src.EndKey != nil && src.KeyType == connectors.KeyTypeInteger {
		if _, err := parseInt(*src.EndKey); err != nil {
			errs = append(errs, fmt.Sprintf("source.end_key %q is not an integer", *src.EndKey))
		}
	}

	// Destination
	dst := c.Destination
	if dst.Kind == "" {
		dst.Kind = ConnectionKindSnowflake
	}
	if dst.Kind != ConnectionKindSnowflake && dst.Kind != ConnectionKindMemory {
		errs = append(errs, fmt.Sprintf("unsupported destination kind %q (v1: snowflake)", dst.Kind))
	}
	if err := ValidateIdentifier("destination.schema", dst.Schema, false); err != nil {
		errs = append(errs, err.Error())
	}
	if err := ValidateIdentifier("destination.table", dst.Table, true); err != nil {
		errs = append(errs, err.Error())
	}
	if err := ValidateIdentifier("destination.database", dst.Database, false); err != nil {
		errs = append(errs, err.Error())
	}
	if err := ValidateIdentifier("destination.staging_schema", dst.StagingSchema, false); err != nil {
		errs = append(errs, err.Error())
	}
	for i, k := range dst.MergeKeys {
		if err := ValidateIdentifier(fmt.Sprintf("destination.merge_keys[%d]", i), k, true); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if c.WriteSemantics == WriteSemanticsMergeUpsert && len(dst.MergeKeys) == 0 {
		errs = append(errs, "destination.merge_keys is required for merge_upsert write semantics")
	}
	if c.WriteSemantics == WriteSemanticsReplacePartition {
		if err := ValidateIdentifier("destination.partition_column", dst.PartitionColumn, true); err != nil {
			errs = append(errs, err.Error())
		}
	}

	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func parseInt(s string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
}

// Validate checks basic connection invariants. Secrets are references.
func (c Connection) Validate() error {
	var errs []string
	if strings.TrimSpace(c.Name) == "" {
		errs = append(errs, "name is required")
	}
	if len(c.Name) > 200 {
		errs = append(errs, "name is too long")
	}
	switch c.Kind {
	case ConnectionKindPostgres, ConnectionKindSnowflake, ConnectionKindDynamoDB, ConnectionKindMemory:
	default:
		errs = append(errs, fmt.Sprintf("unsupported kind %q", c.Kind))
	}
	if c.Kind != ConnectionKindMemory {
		if err := ValidateSecretRef(c.SecretRef); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if err := RejectPlaintextSecrets(c.Config); err != nil {
		errs = append(errs, err.Error())
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// secretRefRe restricts secret references to known schemes.
var secretRefRe = regexp.MustCompile(`^(env|file|vault|aws-secrets-manager|gcp-secret-manager|azure-key-vault|k8s-secret|kubernetes-secret)://[A-Za-z0-9_\-./#@:+]+$`)

// ValidateSecretRef checks that secretRef is a reference, not a plaintext secret.
func ValidateSecretRef(secretRef string) error {
	if secretRef == "" {
		return fmt.Errorf("secret_ref is required (e.g. env://SOURCE_DB_PASSWORD, file:///run/secrets/db); never plaintext")
	}
	if !secretRefRe.MatchString(secretRef) {
		return fmt.Errorf("secret_ref %q must be a secret reference URI (env://VAR, file:///path, vault://...); plaintext secrets are rejected", redact(secretRef))
	}
	return nil
}

// plaintextSecretKeys are config keys that must never hold secrets.
var plaintextSecretKeys = map[string]bool{
	"password": true, "passwd": true, "secret": true, "token": true,
	"api_key": true, "apikey": true, "access_key": true, "secret_key": true,
	"private_key": true, "credentials": true, "connection_string": true,
	"dsn": true, "url_with_password": true, "session_token": true,
}

// RejectPlaintextSecrets scans config_json for keys that must not hold secrets.
func RejectPlaintextSecrets(cfg map[string]any) error {
	for k, v := range cfg {
		norm := strings.ToLower(strings.TrimSpace(k))
		if plaintextSecretKeys[norm] {
			return fmt.Errorf("config key %q must not contain plaintext secrets; use secret_ref", k)
		}
		if s, ok := v.(string); ok && strings.Contains(s, "://") {
			// Reject URIs that embed a password in userinfo.
			if u, err := url.Parse(s); err == nil && u.User != nil {
				if _, hasPassword := u.User.Password(); hasPassword {
					return fmt.Errorf("config key %q appears to embed credentials in a URI; use secret_ref", k)
				}
			}
		}
	}
	return nil
}

func redact(s string) string {
	if len(s) <= 4 {
		return "****"
	}
	return s[:2] + "****" + s[len(s)-2:]
}
