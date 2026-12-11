package jobs

import (
	"strings"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
)

func validCfg() JobConfig {
	c := DefaultJobConfig()
	c.Source.Table = "customers"
	c.Source.KeyColumn = "id"
	c.Source.KeyType = connectors.KeyTypeInteger
	c.Destination.Table = "customers"
	c.Destination.Schema = "PUBLIC"
	c.Destination.MergeKeys = []string{"id"}
	return c
}

func TestValidConfigPasses(t *testing.T) {
	if err := validCfg().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestRejectUnsafeIdentifiers(t *testing.T) {
	bad := []string{
		"customers; DROP TABLE users",
		"customers\"; --",
		"custo mers",
		"1customers",
		"customers.users", // schema-qualified must be split
		"CUSTOMERS",       // allowed! case; skip
		"customers\x00",
		"customers\n",
		"customers'",
		"customers--",
	}
	for _, b := range bad {
		if b == "CUSTOMERS" {
			continue
		}
		c := validCfg()
		c.Source.Table = b
		if err := c.Validate(); err == nil {
			t.Fatalf("unsafe table name %q accepted", b)
		}
	}
	// key column injection
	c := validCfg()
	c.Source.KeyColumn = "id FROM users; --"
	if err := c.Validate(); err == nil {
		t.Fatal("unsafe key column accepted")
	}
	// destination injection
	c = validCfg()
	c.Destination.Table = `x"; DROP TABLE t; --`
	if err := c.Validate(); err == nil {
		t.Fatal("unsafe destination table accepted")
	}
	// merge key injection
	c = validCfg()
	c.Destination.MergeKeys = []string{"id); DROP TABLE x;--"}
	if err := c.Validate(); err == nil {
		t.Fatal("unsafe merge key accepted")
	}
}

func TestRejectPlaintextSecretsInConnectionConfig(t *testing.T) {
	secretKeys := []string{"password", "PASSWORD", "secret", "token", "api_key", "apikey", "access_key", "secret_key", "private_key", "credentials", "connection_string", "dsn"}
	for _, k := range secretKeys {
		err := RejectPlaintextSecrets(map[string]any{k: "supersecret"})
		if err == nil {
			t.Fatalf("plaintext secret key %q accepted", k)
		}
	}
	// embedded password in URI
	if err := RejectPlaintextSecrets(map[string]any{"url": "postgres://user:pass@host/db"}); err == nil {
		t.Fatal("embedded URI password accepted")
	}
	// benign config passes
	if err := RejectPlaintextSecrets(map[string]any{"host": "db", "port": 5432, "user": "app", "sslmode": "require"}); err != nil {
		t.Fatalf("benign config rejected: %v", err)
	}
}

func TestConnectionValidateSecretRef(t *testing.T) {
	good := []string{"env://SOURCE_DB_DSN", "file:///run/secrets/db", "vault://secret/data/db#password", "aws-secrets-manager://prod/db"}
	for _, ref := range good {
		c := Connection{Name: "x", Kind: ConnectionKindPostgres, SecretRef: ref}
		if err := c.Validate(); err != nil {
			t.Fatalf("secret_ref %q rejected: %v", ref, err)
		}
	}
	bad := []string{"", "hunter2", "postgres://user:pass@host/db", "PASSWORD=x", "env://", "ftp://x"}
	for _, ref := range bad {
		c := Connection{Name: "x", Kind: ConnectionKindPostgres, SecretRef: ref}
		if err := c.Validate(); err == nil {
			t.Fatalf("secret_ref %q accepted", ref)
		}
	}
}

func TestWriteSemanticsValidation(t *testing.T) {
	c := validCfg()
	c.WriteSemantics = "upsert" // not a supported mode
	if err := c.Validate(); err == nil {
		t.Fatal("invalid write_semantics accepted")
	}

	c = validCfg()
	c.WriteSemantics = WriteSemanticsAppend
	c.Destination.MergeKeys = nil
	if err := c.Validate(); err != nil {
		t.Fatalf("append shouldn't need merge keys: %v", err)
	}

	c = validCfg()
	c.WriteSemantics = WriteSemanticsMergeUpsert
	c.Destination.MergeKeys = nil
	if err := c.Validate(); err == nil {
		t.Fatal("merge_upsert without merge keys accepted")
	}

	c = validCfg()
	c.WriteSemantics = WriteSemanticsReplacePartition
	c.Destination.MergeKeys = nil
	c.Destination.PartitionColumn = "created_day"
	if err := c.Validate(); err != nil {
		t.Fatalf("replace_partition with partition column rejected: %v", err)
	}
	c.Destination.PartitionColumn = ""
	if err := c.Validate(); err == nil {
		t.Fatal("replace_partition without partition column accepted")
	}
}

func TestBoundsValidation(t *testing.T) {
	c := validCfg()
	c.BatchSize = 0
	if err := c.Validate(); err == nil {
		t.Fatal("batch_size 0 accepted")
	}
	c.BatchSize = 1001_000_000
	if err := c.Validate(); err == nil {
		t.Fatal("huge batch accepted")
	}
	c = validCfg()
	c.Concurrency = 0
	if err := c.Validate(); err == nil {
		t.Fatal("concurrency 0 accepted")
	}
	c = validCfg()
	c.MaxAttempts = 0
	if err := c.Validate(); err == nil {
		t.Fatal("max_attempts 0 accepted")
	}
	c = validCfg()
	c.Source.KeyType = "uuid" // not supported in v1
	if err := c.Validate(); err == nil {
		t.Fatal("unsupported key type accepted")
	}
}

func TestKeysetSelectionValidation(t *testing.T) {
	c := validCfg()
	s := "abc"
	c.Source.StartKey = &s
	if err := c.Validate(); err == nil {
		t.Fatal("non-integer start key accepted for integer key type")
	}
	s = "42"
	c.Source.StartKey = &s
	if err := c.Validate(); err != nil {
		t.Fatalf("integer start key rejected: %v", err)
	}
}

func TestValidateIdentifier(t *testing.T) {
	if err := ValidateIdentifier("f", "snake_case_1", true); err != nil {
		t.Fatal(err)
	}
	if err := ValidateIdentifier("f", "", true); err == nil {
		t.Fatal("empty required accepted")
	}
	if err := ValidateIdentifier("f", "", false); err != nil {
		t.Fatal("empty optional rejected")
	}
}

func TestSecretRefRedactionInErrors(t *testing.T) {
	err := ValidateSecretRef("postgres://user:supersecret@host/db")
	if err == nil {
		t.Fatal("expected rejection")
	}
	if strings.Contains(err.Error(), "supersecret") {
		t.Fatalf("error leaks secret: %v", err)
	}
}
