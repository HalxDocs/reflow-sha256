package postgres

import (
	"context"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/connectors/contracttest"
	"github.com/HalxDocs/reflow/internal/jobs"
)

// destFixture creates a target table plus the batch log in the public schema
// and returns a Destination bound to it. The table is dropped on cleanup.
func destFixture(t *testing.T) (*Destination, string) {
	t.Helper()
	pool := testPool(t)
	table := randName("reflow_dest")

	if _, err := pool.Exec(t.Context(), `CREATE TABLE `+QuoteIdent(table)+
		` (id BIGINT PRIMARY KEY, name TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(t.Context(), `DROP TABLE `+QuoteIdent(table)) })

	spec := connectors.WriteSpec{
		Schema:         "public",
		Table:          table,
		MergeKeys:      []string{"id"},
		WriteSemantics: jobs.WriteSemanticsMergeUpsert,
		Columns:        []string{"id", "name"},
	}
	d := NewDestinationFromPool(pool, spec)
	if err := d.Prepare(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	// Isolate the batch marker by table so parallel tests cannot collide.
	if _, err := pool.Exec(t.Context(), `DELETE FROM `+BatchLogTableName("public")); err != nil {
		t.Fatal(err)
	}
	if err := d.Validate(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	return d, table
}

func batchOf(id string, rows ...connectors.Record) connectors.Batch {
	return connectors.Batch{
		ID:          id,
		RunID:       "run-test",
		PartitionID: "p0",
		BatchKey:    id,
		Records:     rows,
		SourceCount: len(rows),
	}
}

func countRows(t *testing.T, d *Destination, table string) int {
	t.Helper()
	var n int
	if err := d.pool.QueryRow(t.Context(), `SELECT count(*) FROM `+QuoteIdent(table)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDestinationMergeUpsertIsIdempotent(t *testing.T) {
	d, table := destFixture(t)

	b := batchOf("batch-1",
		connectors.Record{"id": int64(1), "name": "alpha"},
		connectors.Record{"id": int64(2), "name": "beta"},
	)
	res, err := d.WriteBatch(t.Context(), b, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Verified || res.Duplicate {
		t.Fatalf("first write: verified=%v duplicate=%v", res.Verified, res.Duplicate)
	}
	if got := countRows(t, d, table); got != 2 {
		t.Fatalf("rows after first write = %d, want 2", got)
	}

	// Replaying the same idempotency key must not apply the batch again and
	// must report the previously recorded destination count.
	res, err = d.WriteBatch(t.Context(), b, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Duplicate || !res.Verified {
		t.Fatalf("replay: verified=%v duplicate=%v, want true/true", res.Verified, res.Duplicate)
	}
	if res.DestinationCount != 2 {
		t.Fatalf("replay destination_count = %d, want 2", res.DestinationCount)
	}
	if got := countRows(t, d, table); got != 2 {
		t.Fatalf("rows after replay = %d, want 2", got)
	}
}

func TestDestinationMergeUpsertUpdatesExistingRows(t *testing.T) {
	d, table := destFixture(t)

	b1 := batchOf("batch-a", connectors.Record{"id": int64(1), "name": "old"})
	if _, err := d.WriteBatch(t.Context(), b1, b1.ID); err != nil {
		t.Fatal(err)
	}
	b2 := batchOf("batch-b", connectors.Record{"id": int64(1), "name": "new"})
	if _, err := d.WriteBatch(t.Context(), b2, b2.ID); err != nil {
		t.Fatal(err)
	}

	var name string
	if err := d.pool.QueryRow(t.Context(), `SELECT name FROM `+QuoteIdent(table)+` WHERE id = 1`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "new" {
		t.Fatalf("name = %q, want new", name)
	}
	if got := countRows(t, d, table); got != 1 {
		t.Fatalf("rows = %d, want 1", got)
	}
}

func TestDestinationAppendReplayDoesNotDoubleWrite(t *testing.T) {
	pool := testPool(t)
	table := randName("reflow_dest_append")
	if _, err := pool.Exec(t.Context(), `CREATE TABLE `+QuoteIdent(table)+
		` (id BIGINT, name TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(t.Context(), `DROP TABLE `+QuoteIdent(table)) })

	spec := connectors.WriteSpec{
		Schema:         "public",
		Table:          table,
		WriteSemantics: jobs.WriteSemanticsAppend,
		Columns:        []string{"id", "name"},
	}
	d := NewDestinationFromPool(pool, spec)
	if err := d.Prepare(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `DELETE FROM `+BatchLogTableName("public")); err != nil {
		t.Fatal(err)
	}

	b := batchOf("append-1", connectors.Record{"id": int64(1), "name": "x"})
	if _, err := d.WriteBatch(t.Context(), b, b.ID); err != nil {
		t.Fatal(err)
	}
	res, err := d.WriteBatch(t.Context(), b, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Duplicate {
		t.Fatal("expected append replay to be detected as duplicate")
	}
	if got := countRows(t, d, table); got != 1 {
		t.Fatalf("rows = %d, want 1 (append must not replay)", got)
	}
}

func TestDestinationReconcileStates(t *testing.T) {
	d, _ := destFixture(t)

	recon, err := d.Reconcile(t.Context(), "never-written")
	if err != nil {
		t.Fatal(err)
	}
	if recon.Committed || recon.Status != "not_committed" {
		t.Fatalf("unknown batch: committed=%v status=%q", recon.Committed, recon.Status)
	}

	b := batchOf("recon-1", connectors.Record{"id": int64(7), "name": "seven"})
	if _, err := d.WriteBatch(t.Context(), b, b.ID); err != nil {
		t.Fatal(err)
	}
	recon, err = d.Reconcile(t.Context(), b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !recon.Committed || recon.Status != "committed" || recon.DestinationCount != 1 {
		t.Fatalf("committed batch: %+v", recon)
	}
}

func TestDestinationRejectsUnsafeSpec(t *testing.T) {
	d, _ := destFixture(t)
	cases := []connectors.WriteSpec{
		{Schema: "public", Table: "bad;drop", WriteSemantics: jobs.WriteSemanticsAppend},
		{Schema: "public", Table: "t", WriteSemantics: jobs.WriteSemanticsMergeUpsert}, // no merge keys
		{Schema: "public", Table: "t", WriteSemantics: "bogus"},
	}
	for i, spec := range cases {
		err := d.Validate(t.Context(), spec)
		if err == nil {
			t.Fatalf("case %d: expected validation error", i)
		}
	}
	if err := d.Validate(t.Context(), connectors.WriteSpec{
		Schema: "public", Table: "t", WriteSemantics: jobs.WriteSemanticsReplacePartition,
	}); err == nil {
		t.Fatal("replace_partition without partition_column must fail validation")
	}
}

func TestDestinationEmptyBatchIsNoOp(t *testing.T) {
	d, table := destFixture(t)
	b := batchOf("empty-1")
	res, err := d.WriteBatch(t.Context(), b, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Verified || res.DestinationCount != 0 {
		t.Fatalf("empty batch result = %+v", res)
	}
	if got := countRows(t, d, table); got != 0 {
		t.Fatalf("rows = %d, want 0", got)
	}
}

func replaceFixture(t *testing.T) (*Destination, string) {
	t.Helper()
	pool := testPool(t)
	table := randName("reflow_dest_partition")
	if _, err := pool.Exec(t.Context(), `CREATE TABLE `+QuoteIdent(table)+
		` (id BIGINT PRIMARY KEY, period TEXT NOT NULL, name TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(t.Context(), `DROP TABLE `+QuoteIdent(table)) })

	spec := connectors.WriteSpec{
		Schema:          "public",
		Table:           table,
		WriteSemantics:  jobs.WriteSemanticsReplacePartition,
		PartitionColumn: "period",
		Columns:         []string{"id", "period", "name"},
	}
	d := NewDestinationFromPool(pool, spec)
	if err := d.Prepare(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `DELETE FROM `+BatchLogTableName("public")); err != nil {
		t.Fatal(err)
	}
	return d, table
}

func TestDestinationReplacePartitionReplacesOnlyTouchedPartitions(t *testing.T) {
	d, table := replaceFixture(t)

	seed := batchOf("rp-seed",
		connectors.Record{"id": int64(1), "period": "2024-01", "name": "old-jan"},
		connectors.Record{"id": int64(2), "period": "2024-02", "name": "old-feb"},
	)
	// Seed through append semantics so we control the initial contents.
	seedDest := NewDestinationFromPool(d.pool, connectors.WriteSpec{
		Schema: "public", Table: table, WriteSemantics: jobs.WriteSemanticsAppend,
		Columns: []string{"id", "period", "name"},
	})
	if _, err := seedDest.WriteBatch(t.Context(), seed, "rp-seed"); err != nil {
		t.Fatal(err)
	}

	replacement := batchOf("rp-jan",
		connectors.Record{"id": int64(10), "period": "2024-01", "name": "new-jan"},
	)
	res, err := d.WriteBatch(t.Context(), replacement, replacement.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Verified || res.Duplicate {
		t.Fatalf("replace result = %+v", res)
	}

	rows, err := d.pool.Query(t.Context(),
		`SELECT id, period, name FROM `+QuoteIdent(table)+` ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type row struct {
		id     int64
		period string
		name   string
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.period, &r.name); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("rows = %v, want 2 (jan replaced, feb untouched)", got)
	}
	if got[0].id != 2 || got[0].period != "2024-02" {
		t.Fatalf("feb row changed: %+v", got[0])
	}
	if got[1].id != 10 || got[1].period != "2024-01" || got[1].name != "new-jan" {
		t.Fatalf("jan row not replaced: %+v", got[1])
	}
}

func TestDestinationReplacePartitionReplayIsNoOp(t *testing.T) {
	d, table := replaceFixture(t)
	b := batchOf("rp-replay",
		connectors.Record{"id": int64(1), "period": "2024-03", "name": "march"},
	)
	if _, err := d.WriteBatch(t.Context(), b, b.ID); err != nil {
		t.Fatal(err)
	}
	res, err := d.WriteBatch(t.Context(), b, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Duplicate {
		t.Fatal("replace_partition replay must be detected")
	}
	if got := countRows(t, d, table); got != 1 {
		t.Fatalf("rows = %d, want 1", got)
	}
}

func TestDestinationReplacePartitionRequiresColumnInBatch(t *testing.T) {
	d, _ := replaceFixture(t)
	b := batchOf("rp-missing",
		connectors.Record{"id": int64(1), "name": "no-period"},
	)
	if _, err := d.WriteBatch(t.Context(), b, b.ID); err == nil {
		t.Fatal("expected error when partition_column is absent from the written columns")
	}
}

func TestDestinationContract(t *testing.T) {
	contracttest.ContractTestDestination(t, func(t *testing.T) contracttest.DestinationFixture {
		d, table := destFixture(t)
		return contracttest.DestinationFixture{
			Destination: d,
			Batch: func() connectors.Batch {
				return batchOf("contract-1",
					connectors.Record{"id": int64(1), "name": "one"},
					connectors.Record{"id": int64(2), "name": "two"},
				)
			},
			RowCount: func(ctx context.Context) (int, error) {
				var n int
				err := d.pool.QueryRow(ctx, `SELECT count(*) FROM `+QuoteIdent(table)).Scan(&n)
				return n, err
			},
			Cleanup: func() {},
		}
	})
}
