package contracttest

import (
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
)

// SourceFixture describes a disposable source for contract tests.
type SourceFixture struct {
	Source    connectors.Source
	KeyColumn string
	KeyType   connectors.KeyType
	PageSize  int
	Expected  []string // keys in ascending order
	KeyOf     func(connectors.Record) string
	Cleanup   func()
}

func keysOf(b connectors.Batch, f SourceFixture) []string {
	out := make([]string, 0, len(b.Records))
	for _, rec := range b.Records {
		out = append(out, f.KeyOf(rec))
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ContractTestSource runs the source contract. It asserts stable ordering,
// bounded pages, repeatable reads, and an exhausted cursor after the last page.
func ContractTestSource(t *testing.T, newFixture func(t *testing.T) SourceFixture) {
	t.Helper()

	t.Run("pages are bounded", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		b, err := f.Source.ReadBatch(t.Context(), connectors.Cursor{}, f.PageSize)
		if err != nil {
			t.Fatal(err)
		}
		if len(b.Records) > f.PageSize {
			t.Fatalf("page has %d records, limit %d", len(b.Records), f.PageSize)
		}
	})

	t.Run("reads every key in stable order", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		var got []string
		cursor := connectors.Cursor{}
		for i := 0; ; i++ {
			b, err := f.Source.ReadBatch(t.Context(), cursor, f.PageSize)
			if err != nil {
				t.Fatal(err)
			}
			if len(b.Records) == 0 {
				break
			}
			if len(b.Records) > f.PageSize {
				t.Fatalf("page %d exceeded limit: %d > %d", i, len(b.Records), f.PageSize)
			}
			got = append(got, keysOf(b, f)...)
			cursor = b.NextCursor
			if i > len(f.Expected)/f.PageSize+2 {
				t.Fatal("source did not terminate")
			}
		}
		if !equalStrings(got, f.Expected) {
			t.Fatalf("keys = %v, want %v", got, f.Expected)
		}
	})

	t.Run("same cursor is repeatable", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		start := connectors.Cursor{}
		if len(f.Expected) > 0 {
			// Read one page to obtain a non-initial cursor.
			first, err := f.Source.ReadBatch(t.Context(), start, f.PageSize)
			if err != nil {
				t.Fatal(err)
			}
			start = first.NextCursor
		}
		a, err := f.Source.ReadBatch(t.Context(), start, f.PageSize)
		if err != nil {
			t.Fatal(err)
		}
		b, err := f.Source.ReadBatch(t.Context(), start, f.PageSize)
		if err != nil {
			t.Fatal(err)
		}
		if !equalStrings(keysOf(a, f), keysOf(b, f)) {
			t.Fatalf("repeat read differs: %v vs %v", keysOf(a, f), keysOf(b, f))
		}
	})

	t.Run("cursor after last page is exhausted", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		var cursor connectors.Cursor
		for {
			b, err := f.Source.ReadBatch(t.Context(), cursor, f.PageSize)
			if err != nil {
				t.Fatal(err)
			}
			if len(b.Records) == 0 {
				break
			}
			cursor = b.NextCursor
		}
		last, err := f.Source.ReadBatch(t.Context(), cursor, f.PageSize)
		if err != nil {
			t.Fatal(err)
		}
		if len(last.Records) != 0 {
			t.Fatalf("read after exhaustion returned %d records", len(last.Records))
		}
	})
}
