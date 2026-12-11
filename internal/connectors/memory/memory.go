// Package memory provides in-memory Source + Destination implementations.
// Used by unit tests, the connector contract test suite, local demos, and
// fault-injection recovery tests. Also selectable as kind "memory".
package memory

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/HalxDocs/reflow/internal/checkpoint"
	"github.com/HalxDocs/reflow/internal/connectors"
)

// --- Source -----------------------------------------------------------------

// Source serves a fixed ordered dataset in keyset order.
type Source struct {
	Records   []connectors.Record
	KeyColumn string
	KeyType   connectors.KeyType
	closed    bool
}

// NewSource returns a source over records ordered by key column.
func NewSource(records []connectors.Record, keyColumn string, keyType connectors.KeyType) *Source {
	cp := make([]connectors.Record, len(records))
	copy(cp, records)
	kt := keyType
	if kt == "" {
		kt = connectors.KeyTypeInteger
	}
	sort.Slice(cp, func(i, j int) bool {
		a := fmt.Sprint(cp[i][keyColumn])
		b := fmt.Sprint(cp[j][keyColumn])
		c, _ := checkpoint.CompareKeys(a, b, kt)
		return c < 0
	})
	return &Source{Records: cp, KeyColumn: keyColumn, KeyType: kt}
}

// Plan returns a trivial plan.
func (s *Source) Plan(_ context.Context, spec connectors.ReadSpec) (connectors.Plan, error) {
	n := int64(len(s.Records))
	bs := spec.BatchSize
	if bs <= 0 {
		bs = 1000
	}
	batches := (n + int64(bs) - 1) / int64(bs)
	return connectors.Plan{
		Partitions:       []connectors.Partition{{ID: "partition-0"}},
		EstimatedRecords: &n,
		BatchSize:        bs,
		EstimatedBatches: &batches,
		Concurrency:      1,
		BatchStrategy:    "keyset",
		ConsistencyModel: "immutable_range",
	}, nil
}

// ReadBatch reads up to limit records strictly after cursor.
func (s *Source) ReadBatch(_ context.Context, cursor connectors.Cursor, limit int) (connectors.Batch, error) {
	if s.closed {
		return connectors.Batch{}, fmt.Errorf("source closed")
	}
	if limit <= 0 {
		limit = 1000
	}
	var out []connectors.Record
	for _, rec := range s.Records {
		key := fmt.Sprint(rec[s.KeyColumn])
		if cursor.Valid {
			cmp, err := checkpoint.CompareKeys(key, cursor.Key, s.KeyType)
			if err != nil || cmp <= 0 {
				continue
			}
		}
		out = append(out, rec)
		if len(out) >= limit {
			break
		}
	}
	next := cursor
	if len(out) > 0 {
		next = connectors.Cursor{Key: fmt.Sprint(out[len(out)-1][s.KeyColumn]), Valid: true}
	}
	return connectors.Batch{Records: out, NextCursor: next, SourceCount: len(out)}, nil
}

// Close marks the source closed.
func (s *Source) Close(context.Context) error { s.closed = true; return nil }

// --- Destination ------------------------------------------------------------

// Destination is an idempotent in-memory destination.
type Destination struct {
	mu sync.Mutex

	// WriteSemantics: append | merge_upsert | replace_partition(unsupported)
	WriteSemantics string
	MergeKeys      []string

	// Data holds current destination contents.
	// append mode: every appended record (deduplicated by batch replay only)
	Appended []connectors.Record
	// merge mode: keyed current state keyed by merge key
	Merged map[string]connectors.Record

	committed map[string]int // batchID -> destination count

	// Fault injection knobs (tests).
	FailAfterCommitOnce  map[string]bool // batchID -> inject "committed but response lost"
	FailBeforeCommitOnce map[string]bool
	injected             map[string]bool

	closed bool
}

// NewDestination returns an empty destination.
func NewDestination(writeSemantics string, mergeKeys []string) *Destination {
	if writeSemantics == "" {
		writeSemantics = "append"
	}
	return &Destination{
		WriteSemantics:       writeSemantics,
		MergeKeys:            mergeKeys,
		Merged:               make(map[string]connectors.Record),
		committed:            make(map[string]int),
		FailAfterCommitOnce:  make(map[string]bool),
		FailBeforeCommitOnce: make(map[string]bool),
		injected:             make(map[string]bool),
	}
}

// Validate always succeeds.
func (d *Destination) Validate(context.Context, connectors.WriteSpec) error { return nil }

// Prepare is idempotent.
func (d *Destination) Prepare(context.Context, connectors.WriteSpec) error { return nil }

func mergeKeyOf(rec connectors.Record, keys []string) string {
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprint(rec[k]))
	}
	return strings.Join(parts, "\x1f")
}

// WriteBatch applies batch keyed by idempotencyKey. Repeated attempts replay
// harmlessly: already committed batches return Verified + Duplicate.
func (d *Destination) WriteBatch(_ context.Context, batch connectors.Batch, idempotencyKey string) (connectors.WriteResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return connectors.WriteResult{}, fmt.Errorf("destination closed")
	}
	batchID := idempotencyKey
	if batchID == "" {
		batchID = batch.ID
	}

	// Replayed attempt for an already committed batch.
	if n, ok := d.committed[batchID]; ok {
		return connectors.WriteResult{
			BatchID:          batchID,
			SourceCount:      batch.SourceCount,
			DestinationCount: n,
			Verified:         true,
			Duplicate:        true,
		}, nil
	}

	if d.FailBeforeCommitOnce[batchID] && !d.injected[batchID+":before"] {
		d.injected[batchID+":before"] = true
		return connectors.WriteResult{}, fmt.Errorf("injected failure before commit: %w", connectors.ErrRetryable)
	}

	count := len(batch.Records)
	switch d.WriteSemantics {
	case "merge_upsert":
		for _, rec := range batch.Records {
			k := mergeKeyOf(rec, d.MergeKeys)
			d.Merged[k] = rec
		}
	default: // append
		for _, rec := range batch.Records {
			tagged := make(connectors.Record, len(rec)+1)
			for k, v := range rec {
				tagged[k] = v
			}
			tagged["_reflow_batch_id"] = batchID
			d.Appended = append(d.Appended, tagged)
		}
	}

	d.committed[batchID] = count

	if d.FailAfterCommitOnce[batchID] && !d.injected[batchID+":after"] {
		d.injected[batchID+":after"] = true
		// The destination committed, but the caller cannot know. Reflow must
		// reconcile, not blindly duplicate.
		return connectors.WriteResult{}, fmt.Errorf("injected lost response after commit: %w", connectors.ErrUncertain)
	}

	return connectors.WriteResult{
		BatchID:          batchID,
		SourceCount:      batch.SourceCount,
		DestinationCount: count,
		Verified:         true,
	}, nil
}

// Reconcile checks whether batchID committed.
func (d *Destination) Reconcile(_ context.Context, batchID string) (connectors.ReconcileResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n, ok := d.committed[batchID]; ok {
		return connectors.ReconcileResult{
			BatchID:          batchID,
			Committed:        true,
			DestinationCount: n,
			Status:           "committed",
		}, nil
	}
	return connectors.ReconcileResult{BatchID: batchID, Committed: false, Status: "not_committed"}, nil
}

// Close closes the destination.
func (d *Destination) Close(context.Context) error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	return nil
}

// CommittedCount returns number of unique committed batches.
func (d *Destination) CommittedCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.committed)
}

// AppendedCount returns number of appended records.
func (d *Destination) AppendedCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.Appended)
}

// MergedCount returns number of merged keys.
func (d *Destination) MergedCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.Merged)
}

// UniqueLogicalCount returns unique logical records. In append mode it counts
// all appended rows; in merge mode it counts merged keys.
func (d *Destination) UniqueLogicalCount() int {
	if d.WriteSemantics == "merge_upsert" {
		return d.MergedCount()
	}
	return d.AppendedCount()
}

var _ connectors.Source = (*Source)(nil)
var _ connectors.Destination = (*Destination)(nil)
