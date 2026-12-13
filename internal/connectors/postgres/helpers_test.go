package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/HalxDocs/reflow/internal/connectors"
)

func TestWrapPgErrorClassifiesSQLSTATEs(t *testing.T) {
	cases := []struct {
		code string
		want error // nil = passthrough
	}{
		{"08006", connectors.ErrRetryable},
		{"40001", connectors.ErrRetryable}, // serialization failure
		{"40P01", connectors.ErrRetryable}, // deadlock
		{"53300", connectors.ErrRetryable}, // too many connections
		{"57P01", connectors.ErrRetryable}, // admin shutdown
		{"22001", connectors.ErrPermanent}, // string too long
		{"23505", connectors.ErrPermanent}, // unique violation
		{"42P01", connectors.ErrPermanent}, // undefined table
		{"XX000", nil},                     // internal error: passthrough
	}
	for _, tc := range cases {
		err := wrapPgError(fmt.Errorf("ctx: %w", &pgconn.PgError{Code: tc.code, Message: "boom"}))
		if tc.want == nil {
			if errors.Is(err, connectors.ErrRetryable) || errors.Is(err, connectors.ErrPermanent) {
				t.Fatalf("%s: unexpectedly classified: %v", tc.code, err)
			}
			continue
		}
		if !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", tc.code, err, tc.want)
		}
	}
}

func TestWrapPgErrorPassthrough(t *testing.T) {
	if wrapPgError(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	plain := errors.New("plain")
	if err := wrapPgError(plain); !errors.Is(err, plain) {
		t.Fatalf("plain error changed: %v", err)
	}
}

func TestKeyValueParsing(t *testing.T) {
	v, err := keyValue(" 42 ", connectors.KeyTypeInteger)
	if err != nil || v != int64(42) {
		t.Fatalf("integer key = %v (%T), %v", v, v, err)
	}
	if _, err := keyValue("not-a-number", connectors.KeyTypeInteger); err == nil {
		t.Fatal("expected parse error")
	}
	v, err = keyValue("abc", connectors.KeyTypeText)
	if err != nil || v != "abc" {
		t.Fatalf("text key = %v, %v", v, err)
	}
}

func TestPGTypeClassification(t *testing.T) {
	for _, typ := range []string{"smallint", "integer", "bigint", "int2", "int4", "int8"} {
		if !integerPGTypes()[typ] {
			t.Fatalf("%q should be an integer PG type", typ)
		}
	}
	for _, typ := range []string{"text", "character varying", "varchar", "citext"} {
		if !textPGTypes()[typ] {
			t.Fatalf("%q should be a text PG type", typ)
		}
	}
	if integerPGTypes()["text"] || textPGTypes()["bigint"] {
		t.Fatal("type classes must be disjoint")
	}
}
