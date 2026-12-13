// Package contracttest contains reusable black-box contract tests for
// connector implementations.
//
// The tests exercise the guarantees Reflow's recovery model depends on:
// a committed batch is observable through Reconcile, replaying the same
// idempotency key does not apply the batch twice, and an unknown batch is
// reported as not committed. Connector authors supply a small fixture; the
// harness owns the assertions.
package contracttest

import (
	"context"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
)

// DestinationFixture describes a disposable destination for contract tests.
type DestinationFixture struct {
	// Destination must be configured for merge_upsert on a stable key.
	Destination connectors.Destination
	// Batch returns a batch whose records are written exactly once by the
	// harness. The same value is reused to test replay.
	Batch func() connectors.Batch
	// RowCount reports the number of logical rows currently visible in the
	// destination. It must be cheap and deterministic.
	RowCount func(ctx context.Context) (int, error)
	// Cleanup releases the destination and drops any scratch state.
	Cleanup func()
}

// ContractTestDestination runs the destination contract. The fixture is
// created once per subtest so tests cannot contaminate each other.
func ContractTestDestination(t *testing.T, newFixture func(t *testing.T) DestinationFixture) {
	t.Helper()

	t.Run("unknown batch is not committed", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		recon, err := f.Destination.Reconcile(t.Context(), "contract-never-written")
		if err != nil {
			t.Fatal(err)
		}
		if recon.Committed {
			t.Fatal("unknown batch reported as committed")
		}
	})

	t.Run("write is visible through reconcile", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		b := f.Batch()
		res, err := f.Destination.WriteBatch(t.Context(), b, b.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Verified {
			t.Fatal("write result not verified")
		}
		recon, err := f.Destination.Reconcile(t.Context(), b.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !recon.Committed {
			t.Fatal("committed batch not confirmed by reconcile")
		}
		if recon.DestinationCount != len(b.Records) {
			t.Fatalf("reconcile count = %d, want %d", recon.DestinationCount, len(b.Records))
		}
	})

	t.Run("replay does not duplicate rows", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		b := f.Batch()
		if _, err := f.Destination.WriteBatch(t.Context(), b, b.ID); err != nil {
			t.Fatal(err)
		}
		before, err := f.RowCount(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		res, err := f.Destination.WriteBatch(t.Context(), b, b.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Duplicate {
			t.Fatal("replay was not reported as duplicate")
		}
		after, err := f.RowCount(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if after != before {
			t.Fatalf("replay changed row count: before=%d after=%d", before, after)
		}
	})

	t.Run("empty batch is a verified no-op", func(t *testing.T) {
		f := newFixture(t)
		defer f.Cleanup()
		before, err := f.RowCount(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		b := connectors.Batch{ID: "contract-empty", SourceCount: 0}
		res, err := f.Destination.WriteBatch(t.Context(), b, b.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Verified {
			t.Fatal("empty batch not verified")
		}
		after, err := f.RowCount(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if after != before {
			t.Fatalf("empty batch changed row count: before=%d after=%d", before, after)
		}
	})
}
