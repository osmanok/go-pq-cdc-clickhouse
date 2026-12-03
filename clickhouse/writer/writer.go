package writer

import (
	"context"

	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
)

// Writer writes normalized batches and DDL barriers to ClickHouse.
type Writer interface {
	WriteBatch(ctx context.Context, batch *clickhouse.Batch) (*clickhouse.BatchResult, error)
	TruncateTable(ctx context.Context, database, table string) error
	Close() error
}
