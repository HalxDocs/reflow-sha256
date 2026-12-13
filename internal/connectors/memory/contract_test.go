package memory

import (
	"context"
	"testing"

	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/connectors/contracttest"
)

func TestDestinationContract(t *testing.T) {
	contracttest.ContractTestDestination(t, func(t *testing.T) contracttest.DestinationFixture {
		d := NewDestination("merge_upsert", []string{"id"})
		return contracttest.DestinationFixture{
			Destination: d,
			Batch: func() connectors.Batch {
				return connectors.Batch{
					ID: "contract-1",
					Records: []connectors.Record{
						{"id": int64(1), "name": "one"},
						{"id": int64(2), "name": "two"},
					},
					SourceCount: 2,
				}
			},
			RowCount: func(context.Context) (int, error) { return d.MergedCount(), nil },
			Cleanup:  func() {},
		}
	})
}
