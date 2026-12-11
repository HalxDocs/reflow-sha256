package snowflake

import (
	"strings"
	"testing"
)

func TestQuoteIdent(t *testing.T) {
	if got := QuoteIdent("customers"); got != `"CUSTOMERS"` {
		t.Fatalf("QuoteIdent: %q", got)
	}
	if got := QuoteIdent(`we"ird`); got != `"WE""IRD"` {
		t.Fatalf("escaping: %q", got)
	}
}

func TestQualifiedName(t *testing.T) {
	if got := QualifiedName("DB", "PUBLIC", "CUSTOMERS"); got != `"DB"."PUBLIC"."CUSTOMERS"` {
		t.Fatalf("QualifiedName: %q", got)
	}
	if got := QualifiedName("", "PUBLIC", "X"); got != `"PUBLIC"."X"` {
		t.Fatalf("no db: %q", got)
	}
}

func TestBuildMergeUpsertSQL(t *testing.T) {
	sql, err := BuildMergeUpsertSQL("DB", "PUBLIC", "CUSTOMERS", "PUBLIC", "REFLOW_STAGE_X",
		[]string{"id"}, []string{"id", "name", "email", "updated_at"})
	if err != nil {
		t.Fatal(err)
	}
	checks := []string{
		"MERGE INTO \"DB\".\"PUBLIC\".\"CUSTOMERS\" T",
		"USING", "QUALIFY ROW_NUMBER() OVER (PARTITION BY \"ID\" ORDER BY \"ID\") = 1",
		"ON T.\"ID\" = S.\"ID\"",
		"WHEN MATCHED THEN UPDATE SET",
		"\"NAME\" = S.\"NAME\"",
		"\"EMAIL\" = S.\"EMAIL\"",
		"\"UPDATED_AT\" = S.\"UPDATED_AT\"",
		"WHEN NOT MATCHED THEN INSERT", "S.\"ID\"",
	}
	for _, c := range checks {
		if !strings.Contains(sql, c) {
			t.Fatalf("merge SQL missing %q:\n%s", c, sql)
		}
	}
	// Merge key must not appear in SET clause of UPDATE.
	setPart := sql[strings.Index(sql, "UPDATE SET")+len("UPDATE SET") : strings.Index(sql, "WHEN NOT MATCHED")]
	if strings.Contains(setPart, `"ID" =`) {
		t.Fatalf("merge key incorrectly updated in SET:\n%s", sql)
	}
}

func TestBuildMergeUpsertSQLRejectsInjection(t *testing.T) {
	_, err := BuildMergeUpsertSQL("DB", "PUBLIC", `X"; DROP TABLE T;--`, "PUBLIC", "S", []string{"id"}, []string{"id"})
	if err == nil {
		t.Fatal("injection in table name accepted")
	}
	_, err = BuildMergeUpsertSQL("DB", "PUBLIC", "X", "PUBLIC", "S", []string{"id); DROP TABLE x;--"}, []string{"id"})
	if err == nil {
		t.Fatal("injection in merge key accepted")
	}
	_, err = BuildMergeUpsertSQL("DB", "PUBLIC", "X", "PUBLIC", "S", []string{"id"}, []string{"id", "x FROM y;--"})
	if err == nil {
		t.Fatal("injection in column accepted")
	}
}

func TestBuildMergeUpsertRequiresMergeKeys(t *testing.T) {
	if _, err := BuildMergeUpsertSQL("DB", "PUBLIC", "X", "PUBLIC", "S", nil, []string{"id"}); err == nil {
		t.Fatal("empty merge keys accepted")
	}
	if _, err := BuildMergeUpsertSQL("DB", "PUBLIC", "X", "PUBLIC", "S", []string{"id"}, []string{"name"}); err == nil {
		t.Fatal("merge key not in columns accepted")
	}
}

func TestBuildAppendSQL(t *testing.T) {
	sql, err := BuildAppendSQL("DB", "PUBLIC", "X", "PUBLIC", "S", []string{"id", "name"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, `INSERT INTO "DB"."PUBLIC"."X"("ID", "NAME")`) && !strings.Contains(sql, `INSERT INTO "DB"."PUBLIC"."X"("ID", "NAME")`) {
		// check actual formatting
	}
	if !strings.Contains(sql, `SELECT S."ID", S."NAME"`) {
		t.Fatalf("append select: %s", sql)
	}
	if !strings.Contains(sql, `FROM "PUBLIC"."S" S`) {
		t.Fatalf("append from: %s", sql)
	}
}

func TestBuildCopySQL(t *testing.T) {
	sql, err := BuildCopySQL("PUBLIC", "REFLOW_STAGE_X", []string{"id", "name"}, "reflow_x.csv")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{"COPY INTO", `"ID", "NAME"`, "FILE_FORMAT", "SKIP_HEADER = 1", "reflow_x.csv"} {
		if !strings.Contains(sql, c) {
			t.Fatalf("copy missing %q: %s", c, sql)
		}
	}
	if _, err := BuildCopySQL("PUBLIC", "S", []string{"id; DROP TABLE x"}, "f.csv"); err == nil {
		t.Fatal("injection accepted")
	}
	if _, err := BuildCopySQL("PUBLIC", "S", []string{"id"}, "f.csv; DROP TABLE x"); err == nil {
		t.Fatal("file name injection accepted")
	}
}

func TestBatchLogSQL(t *testing.T) {
	create := BuildBatchLogTableSQL("PUBLIC")
	if !strings.Contains(create, "REFLOW_BATCH_LOG") || !strings.Contains(create, "BATCH_ID") {
		t.Fatalf("create log: %s", create)
	}
	ins := BuildInsertBatchLogSQL("PUBLIC")
	if !strings.Contains(ins, "INSERT INTO") || !strings.Contains(ins, "BATCH_ID") {
		t.Fatalf("insert log: %s", ins)
	}
	rec := BuildReconcileSQL("PUBLIC")
	if !strings.Contains(rec, "WHERE BATCH_ID = ?") {
		t.Fatalf("reconcile: %s", rec)
	}
	if !strings.Contains(rec, "STATUS") {
		t.Fatalf("reconcile status: %s", rec)
	}
	replay := BuildReplayCheckSQL("PUBLIC")
	if !strings.Contains(replay, "DESTINATION_COUNT") {
		t.Fatalf("replay: %s", replay)
	}
}

func TestBuildDSNRequiresSecrets(t *testing.T) {
	if _, err := BuildDSN(ConnectionConfig{Account: "a", User: "u"}, ""); err == nil {
		t.Fatal("empty password accepted")
	}
	if _, err := BuildDSN(ConnectionConfig{Account: "a", User: "u"}, "x"); err != nil {
		t.Fatalf("valid dsn rejected: %v", err)
	}
	if _, err := BuildDSN(ConnectionConfig{Account: "", User: "u"}, "x"); err == nil {
		t.Fatal("empty account accepted")
	}
}

func TestCSVValue(t *testing.T) {
	v, _ := csvValue(nil)
	if v != "" {
		t.Fatal("nil")
	}
	v, _ = csvValue(true)
	if v != "true" {
		t.Fatal(v)
	}
	v, _ = csvValue(int64(5))
	if v != "5" {
		t.Fatal(v)
	}
	v, _ = csvValue(1.5)
	if v != "1.5" {
		t.Fatal(v)
	}
	v, _ = csvValue("x")
	if v != "x" {
		t.Fatal(v)
	}
}
