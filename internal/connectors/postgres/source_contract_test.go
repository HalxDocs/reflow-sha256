package postgres

import (
	"fmt"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/connectors/contracttest"
)

func TestSourceContract(t *testing.T) {
	contracttest.ContractTestSource(t, func(t *testing.T) contracttest.SourceFixture {
		pool := testPool(t)
		table := randName("reflow_contract_src")
		if _, err := pool.Exec(t.Context(), `CREATE TABLE `+QuoteIdent(table)+` (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = pool.Exec(t.Context(), `DROP TABLE `+QuoteIdent(table)) })

		expected := make([]string, 0, 25)
		for i := 1; i <= 25; i++ {
			if _, err := pool.Exec(t.Context(), `INSERT INTO `+QuoteIdent(table)+` (id, name) VALUES ($1,$2)`,
				i, fmt.Sprintf("rec-%d", i)); err != nil {
				t.Fatal(err)
			}
			expected = append(expected, fmt.Sprint(i))
		}
		src := NewSourceFromPool(pool, connectors.ReadSpec{
			Table: table, KeyColumn: "id", KeyType: connectors.KeyTypeInteger,
		})
		return contracttest.SourceFixture{
			Source:    src,
			KeyColumn: "id",
			KeyType:   connectors.KeyTypeInteger,
			PageSize:  7,
			Expected:  expected,
			KeyOf: func(rec connectors.Record) string {
				return fmt.Sprint(rec["id"])
			},
			Cleanup: func() {},
		}
	})
}
