package postgres

import (
	"strings"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
)

func TestBuildDeletePartitionSQL(t *testing.T) {
	got := buildDeletePartitionSQL(`"public"."t"`, "_reflow_stage_abc", "period")
	want := `DELETE FROM "public"."t" WHERE "period" IN (SELECT DISTINCT "period" FROM "_reflow_stage_abc")`
	if got != want {
		t.Fatalf("sql =\n%s\nwant\n%s", got, want)
	}
}

func TestBuildApplySQLReplacePartitionIsPlainInsert(t *testing.T) {
	got, err := buildApplySQL(`"public"."t"`, "_stage", []string{"id", "period", "name"},
		connectors.WriteSpec{WriteSemantics: jobs.WriteSemanticsReplacePartition})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, `INSERT INTO "public"."t" ("id", "period", "name") SELECT`) {
		t.Fatalf("unexpected sql: %s", got)
	}
	if strings.Contains(got, "ON CONFLICT") {
		t.Fatalf("replace_partition must not use ON CONFLICT: %s", got)
	}
}

func TestBuildApplySQLMergeUpsertExcludesKeyFromUpdates(t *testing.T) {
	got, err := buildApplySQL(`"public"."t"`, "_stage", []string{"id", "name"},
		connectors.WriteSpec{WriteSemantics: jobs.WriteSemanticsMergeUpsert, MergeKeys: []string{"id"}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, `"id" = EXCLUDED."id"`) {
		t.Fatalf("merge key must not be updated: %s", got)
	}
	if !strings.Contains(got, `"name" = EXCLUDED."name"`) {
		t.Fatalf("non-key column must be updated: %s", got)
	}
	if !strings.Contains(got, `ON CONFLICT ("id")`) {
		t.Fatalf("missing conflict target: %s", got)
	}
}

func TestBuildApplySQLRejectsUnsafeMergeKey(t *testing.T) {
	if _, err := buildApplySQL(`"public"."t"`, "_stage", []string{"id"},
		connectors.WriteSpec{WriteSemantics: jobs.WriteSemanticsMergeUpsert, MergeKeys: []string{"id; DROP TABLE t"}}); err == nil {
		t.Fatal("expected identifier validation error")
	}
}
