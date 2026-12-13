package memory

import (
	"fmt"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/connectors/contracttest"
)

func TestSourceContract(t *testing.T) {
	contracttest.ContractTestSource(t, func(t *testing.T) contracttest.SourceFixture {
		records := intRecs(25)
		expected := make([]string, 0, len(records))
		for _, rec := range records {
			expected = append(expected, fmt.Sprint(rec["id"]))
		}
		src := NewSource(records, "id", connectors.KeyTypeInteger)
		return contracttest.SourceFixture{
			Source:    src,
			KeyColumn: "id",
			KeyType:   connectors.KeyTypeInteger,
			PageSize:  7,
			Expected:  expected,
			KeyOf:     func(rec connectors.Record) string { return fmt.Sprint(rec["id"]) },
			Cleanup:   func() {},
		}
	})
}
