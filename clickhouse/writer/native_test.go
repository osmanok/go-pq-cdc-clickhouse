package writer

import (
	"context"
	"errors"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockRows struct {
	cols [][3]string
	idx  int
}

func (r *mockRows) Next() bool {
	if r.idx >= len(r.cols) {
		return false
	}
	r.idx++
	return true
}

func (r *mockRows) Scan(dest ...any) error {
	row := r.cols[r.idx-1]
	*(dest[0].(*string)) = row[0]
	*(dest[1].(*string)) = row[1]
	*(dest[2].(*string)) = row[2]
	return nil
}

func (r *mockRows) ScanStruct(any) error             { return nil }
func (r *mockRows) ColumnTypes() []driver.ColumnType { return nil }
func (r *mockRows) Totals(...any) error              { return nil }
func (r *mockRows) Columns() []string                { return nil }
func (r *mockRows) Close() error                     { return nil }
func (r *mockRows) Err() error                       { return nil }

type mockBatchColumn struct {
	slices []any
	rows   []any
}

func (c *mockBatchColumn) Append(v any) error    { c.slices = append(c.slices, v); return nil }
func (c *mockBatchColumn) AppendRow(v any) error { c.rows = append(c.rows, v); return nil }

type mockBatch struct {
	rows    [][]any
	cols    []*mockBatchColumn
	aborted bool
	sent    bool
	sendErr error
	// rowMode mimics the database/sql (HTTP) batch, which exposes no columns.
	rowMode bool
}

func (b *mockBatch) Abort() error { b.aborted = true; return nil }
func (b *mockBatch) Append(v ...any) error {
	cp := append([]any(nil), v...)
	b.rows = append(b.rows, cp)
	return nil
}
func (b *mockBatch) AppendStruct(any) error { return nil }
func (b *mockBatch) Column(idx int) driver.BatchColumn {
	if b.rowMode {
		return nil
	}
	for len(b.cols) <= idx {
		b.cols = append(b.cols, &mockBatchColumn{})
	}
	return b.cols[idx]
}
func (b *mockBatch) Flush() error                { return nil }
func (b *mockBatch) Send() error                 { b.sent = true; return b.sendErr }
func (b *mockBatch) IsSent() bool                { return b.sent }
func (b *mockBatch) Rows() int                   { return len(b.rows) }
func (b *mockBatch) Columns() []column.Interface { return nil }

type mockClient struct {
	schemaCols   [][3]string
	queryCalls   atomic.Int32
	execQueries  []string
	prepQueries  []string
	batches      []*mockBatch
	sendFailures int32
	sendErr      error
	rowMode      bool
	// hang makes PrepareBatch block until its context ends, like a frozen server.
	hang bool
}

func (c *mockClient) Ping(context.Context) error { return nil }
func (c *mockClient) Close() error               { return nil }
func (c *mockClient) Query(context.Context, string, ...any) (driver.Rows, error) {
	c.queryCalls.Add(1)
	return &mockRows{cols: c.schemaCols}, nil
}
func (c *mockClient) Exec(_ context.Context, query string, _ ...any) error {
	c.execQueries = append(c.execQueries, query)
	return nil
}
func (c *mockClient) PrepareBatch(ctx context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	if c.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c.prepQueries = append(c.prepQueries, query)
	var err error
	if c.sendFailures > 0 {
		c.sendFailures--
		err = c.sendErr
	}
	b := &mockBatch{sendErr: err, rowMode: c.rowMode}
	c.batches = append(c.batches, b)
	return b, nil
}

func testWriterConfig() config.ClickHouseConfig {
	cfg := config.ClickHouseConfig{
		Addresses: []string{"127.0.0.1:9000"},
		Database:  "analytics",
	}
	cfg.SetDefault()
	cfg.Retry.InitialInterval = 5 * time.Millisecond
	cfg.Retry.MaxInterval = 10 * time.Millisecond
	return cfg
}

func TestNativeWriter_WriteBatchAndMetadataInjection(t *testing.T) {
	client := &mockClient{
		schemaCols: [][3]string{
			{"id", "Int64", ""},
			{"name", "Nullable(String)", ""},
			{"_version", "UInt64", ""},
			{"_is_deleted", "UInt8", ""},
			{"_ingested_at", "DateTime64(3, 'UTC')", "DEFAULT"},
		},
	}

	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	batch := &clickhouse.Batch{
		Database: "analytics",
		Table:    "users",
		FirstLSN: pq.LSN(10),
		LastLSN:  pq.LSN(20),
		Actions: []clickhouse.Action{
			{
				Type:     clickhouse.ActionInsert,
				Database: "analytics",
				Table:    "users",
				Values:   map[string]any{"id": int64(1), "name": "Alice"},
				Version:  10,
			},
			{
				Type:     clickhouse.ActionInsert,
				Database: "analytics",
				Table:    "users",
				Values:   map[string]any{"id": int64(2)},
				Version:  20,
				IsDelete: true,
			},
		},
	}

	res, err := w.WriteBatch(context.Background(), batch)
	require.NoError(t, err)
	assert.Equal(t, 2, res.RowCount)
	assert.Equal(t, 1, res.Attempts)
	assert.Equal(t, "slot_a:analytics.users:10-20:2", res.DedupToken)
	require.Len(t, client.prepQueries, 1)
	// _ingested_at is omitted because no action supplies it (uses CH DEFAULT)
	assert.Equal(t, "INSERT INTO `analytics`.`users` (`id`, `name`, `_version`, `_is_deleted`)", client.prepQueries[0])

	require.Len(t, client.batches, 1)
	require.Len(t, client.batches[0].cols, 4)
	assert.Equal(t, []int64{1, 2}, client.batches[0].cols[0].slices[0])
	namePtrs := client.batches[0].cols[1].slices[0].([]*string)
	require.Len(t, namePtrs, 2)
	assert.Equal(t, "Alice", *namePtrs[0])
	assert.Nil(t, namePtrs[1])
	assert.Equal(t, []uint64{10, 20}, client.batches[0].cols[2].slices[0])
	assert.Equal(t, []uint8{0, 1}, client.batches[0].cols[3].slices[0])
}

func TestNativeWriter_RetryTransientAndSchemaRefresh(t *testing.T) {
	t.Run("retries transient EOF and succeeds", func(t *testing.T) {
		client := &mockClient{
			schemaCols:   [][3]string{{"id", "Int64", ""}, {"_version", "UInt64", ""}, {"_is_deleted", "UInt8", ""}},
			sendFailures: 2,
			sendErr:      io.EOF,
		}
		w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
		res, err := w.WriteBatch(context.Background(), &clickhouse.Batch{
			Database: "analytics",
			Table:    "users",
			FirstLSN: 1,
			LastLSN:  1,
			Actions:  []clickhouse.Action{{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1)}}},
		})
		require.NoError(t, err)
		assert.Equal(t, 3, res.Attempts)
		assert.Equal(t, int32(1), client.queryCalls.Load())
	})

	t.Run("refreshes schema once on NO_SUCH_COLUMN_IN_TABLE", func(t *testing.T) {
		client := &mockClient{
			schemaCols:   [][3]string{{"id", "Int64", ""}, {"_version", "UInt64", ""}, {"_is_deleted", "UInt8", ""}},
			sendFailures: 1,
			sendErr:      &ch.Exception{Code: ErrCodeNoSuchColumnInTable, Message: "no such column"},
		}
		w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
		res, err := w.WriteBatch(context.Background(), &clickhouse.Batch{
			Database: "analytics",
			Table:    "users",
			Actions:  []clickhouse.Action{{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1)}}},
		})
		require.NoError(t, err)
		assert.Equal(t, 2, res.Attempts)
		assert.Equal(t, int32(2), client.queryCalls.Load())
	})

	t.Run("fails fast on permanent error", func(t *testing.T) {
		client := &mockClient{
			schemaCols:   [][3]string{{"id", "Int64", ""}},
			sendFailures: 5,
			sendErr:      &ch.Exception{Code: ErrCodeTypeMismatch, Message: "type mismatch"},
		}
		w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
		res, err := w.WriteBatch(context.Background(), &clickhouse.Batch{
			Database: "analytics",
			Table:    "users",
			Actions:  []clickhouse.Action{{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1)}}},
		})
		require.Error(t, err)
		assert.Equal(t, 1, res.Attempts)
		assert.True(t, errors.Is(err, client.sendErr))
	})
}

func TestNativeWriter_TruncateQuery(t *testing.T) {
	client := &mockClient{}
	cfg := testWriterConfig()
	cfg.Cluster = "prod_cluster"
	w := NewNativeWriter(client, nil, cfg, "slot_a", nil)

	require.NoError(t, w.TruncateTable(context.Background(), "analytics", "users"))
	assert.True(t, reflect.DeepEqual(
		[]string{"TRUNCATE TABLE IF EXISTS `analytics`.`users` ON CLUSTER `prod_cluster` SYNC"},
		client.execQueries,
	))
}

// Every snapshot row carries the same snapshot LSN. Two full snapshot batches of
// one table must still get different insert_deduplication_tokens, otherwise a
// deduplicating engine (Replicated*MergeTree) silently drops the second batch.
func TestNativeWriter_SnapshotBatchesGetDistinctDedupTokens(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}, {"_version", "UInt64", ""}, {"_is_deleted", "UInt8", ""}}}
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)

	snapshotBatch := func(ids ...int64) *clickhouse.Batch {
		b := &clickhouse.Batch{Database: "analytics", Table: "users", FirstLSN: 500, LastLSN: 500, Snapshot: true}
		for _, id := range ids {
			b.Actions = append(b.Actions, clickhouse.Action{
				Type: clickhouse.ActionInsert, Values: map[string]any{"id": id},
			})
		}
		return b
	}

	res1, err := w.WriteBatch(context.Background(), snapshotBatch(1, 2))
	require.NoError(t, err)
	res2, err := w.WriteBatch(context.Background(), snapshotBatch(3, 4))
	require.NoError(t, err)

	assert.NotEqual(t, res1.DedupToken, res2.DedupToken)
}

// A retried write must reuse the token of its first attempt, so ClickHouse can
// drop a block that was stored before the client saw the error.
func TestNativeWriter_SnapshotDedupTokenStableAcrossRetries(t *testing.T) {
	client := &mockClient{
		schemaCols:   [][3]string{{"id", "Int64", ""}},
		sendFailures: 1,
		sendErr:      &ch.Exception{Code: ErrCodeTimeoutExceeded},
	}
	var tokens []string
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	w.onToken = func(tok string) { tokens = append(tokens, tok) }

	b := &clickhouse.Batch{Database: "analytics", Table: "users", FirstLSN: 500, LastLSN: 500, Snapshot: true,
		Actions: []clickhouse.Action{{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1)}}}}
	res, err := w.WriteBatch(context.Background(), b)
	require.NoError(t, err)
	require.Equal(t, 2, res.Attempts)
	require.Len(t, tokens, 2)
	assert.Equal(t, tokens[0], tokens[1])
	assert.Equal(t, res.DedupToken, tokens[0])
}

// Over HTTP the batch exposes no columns, so the writer appends converted rows.
// This is the only write path for protocol: http.
func TestNativeWriter_RowPathForHTTPBatches(t *testing.T) {
	client := &mockClient{
		rowMode: true,
		schemaCols: [][3]string{
			{"id", "Int64", ""},
			{"name", "Nullable(String)", ""},
			{"_version", "UInt64", ""},
			{"_is_deleted", "UInt8", ""},
		},
	}
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	res, err := w.WriteBatch(context.Background(), &clickhouse.Batch{
		Database: "analytics", Table: "users", FirstLSN: 10, LastLSN: 20,
		Actions: []clickhouse.Action{
			{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1), "name": "Alice"}, Version: 10},
			{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(2)}, Version: 20, IsDelete: true},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "slot_a:analytics.users:10-20:2", res.DedupToken)

	require.Len(t, client.batches, 1)
	b := client.batches[0]
	assert.True(t, b.sent)
	require.Len(t, b.rows, 2)
	require.Len(t, b.rows[0], 4)
	assert.Equal(t, int64(1), b.rows[0][0])
	assert.Equal(t, uint64(10), b.rows[0][2])
	assert.Equal(t, uint8(0), b.rows[0][3])
	assert.Equal(t, int64(2), b.rows[1][0])
	assert.Nil(t, b.rows[1][1])
	assert.Equal(t, uint64(20), b.rows[1][2])
	assert.Equal(t, uint8(1), b.rows[1][3])
}
