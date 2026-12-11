package main

import (
	"context"

	postgresx "github.com/HalxDocs/reflow/internal/storage/postgres"
)

func migrate(ctx context.Context, dsn string) error {
	pool, err := postgresx.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	return postgresx.Migrate(ctx, pool)
}
