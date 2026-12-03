package batch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/pq"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubWriter struct {
	mu          sync.Mutex
	batches     []*clickhouse.Batch
	writeDelay  time.Duration
	failErr     error
	blockCh     chan struct{}
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func (w *stubWriter) WriteBatch(ctx context.Context, batch *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	cur := w.inFlight.Add(1)
	for {
		prev := w.maxInFlight.Load()
		if cur <= prev || w.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer w.inFlight.Add(-1)

	if w.blockCh != nil {
		select {
		case <-w.blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if w.writeDelay > 0 {
		select {
		case <-time.After(w.writeDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if w.failErr != nil {
		return &clickhouse.BatchResult{Database: batch.Database, Table: batch.Table, RowCount: len(batch.Actions)}, w.failErr
	}

	w.mu.Lock()
	w.batches = append(w.batches, batch)
	w.mu.Unlock()

	return &clickhouse.BatchResult{
		Database: batch.Database,
		Table:    batch.Table,
		RowCount: len(batch.Actions),
		ByteSize: batch.ByteSize,
	}, nil
}

func (w *stubWriter) TruncateTable(context.Context, string, string) error { return nil }
func (w *stubWriter) Close() error                                        { return nil }

func (w *stubWriter) totalRows() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	total := 0
	for _, b := range w.batches {
		total += len(b.Actions)
	}
	return total
}

func TestManager_CountAndTickerFlushAndAckWatermark(t *testing.T) {
	w := &stubWriter{}
	tracker := chcdc.NewAckTracker()

	var ackedCount atomic.Int32
	cfg := config.BatchConfig{
		SizeLimit:          3,
		SnapshotSizeLimit:  5,
		ByteSizeLimit:      "10mb",
		TickerDuration:     60 * time.Millisecond,
		MaxInFlightBatches: 2,
		MaxBufferedBytes:   "32mb",
	}

	mgr := NewManager(cfg, w, tracker, nil, nil, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.StartTicker(ctx)

	// Seq 1 goes to quiet table_a; seqs 2..4 fill table_b and trigger count flush.
	seq1 := tracker.Register(func() error { ackedCount.Add(1); return nil })
	require.NoError(t, mgr.Add(ctx, clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "table_a", Values: map[string]any{"id": 1},
	}, seq1, pq.LSN(1), false))

	for i := 2; i <= 4; i++ {
		seq := tracker.Register(func() error { ackedCount.Add(1); return nil })
		require.NoError(t, mgr.Add(ctx, clickhouse.Action{
			Type: clickhouse.ActionInsert, Database: "db", Table: "table_b", Values: map[string]any{"id": i},
		}, seq, pq.LSN(i), false))
	}

	// Wait briefly for table_b async flush; table_a is still buffered so watermark must be 0.
	require.Eventually(t, func() bool { return w.totalRows() >= 3 }, time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(0), ackedCount.Load(), "must not ack table_b before quiet table_a flushes")

	// Ticker flushes table_a -> watermark advances across all 4 seqs.
	require.Eventually(t, func() bool { return ackedCount.Load() == 4 }, time.Second, 15*time.Millisecond)
	assert.Equal(t, 4, w.totalRows())
	assert.NoError(t, mgr.Close(context.Background()))
}

func TestManager_ByteLimitAndFlushTableBarrier(t *testing.T) {
	w := &stubWriter{writeDelay: 20 * time.Millisecond}
	tracker := chcdc.NewAckTracker()

	cfg := config.BatchConfig{
		SizeLimit:          1000,
		SnapshotSizeLimit:  1000,
		ByteSizeLimit:      "200b",
		TickerDuration:     5 * time.Second,
		MaxInFlightBatches: 4,
		MaxBufferedBytes:   "10mb",
	}
	mgr := NewManager(cfg, w, tracker, nil, nil, nil, nil)
	defer func() { _ = mgr.Close(context.Background()) }()

	seq := tracker.Register(func() error { return nil })
	require.NoError(t, mgr.Add(context.Background(), clickhouse.Action{
		Type:     clickhouse.ActionInsert,
		Database: "db",
		Table:    "logs",
		Values:   map[string]any{"payload": string(make([]byte, 250))},
	}, seq, pq.LSN(10), false))

	// FlushTable waits for any in-flight flush of db.logs
	require.NoError(t, mgr.FlushTable(context.Background(), "db", "logs"))
	assert.Equal(t, 1, w.totalRows())
	assert.Equal(t, uint64(0), tracker.Pending())
}

func TestManager_BackpressureBlocksAndUnblocks(t *testing.T) {
	blockCh := make(chan struct{})
	w := &stubWriter{blockCh: blockCh}
	tracker := chcdc.NewAckTracker()

	cfg := config.BatchConfig{
		SizeLimit:          1,
		SnapshotSizeLimit:  1,
		ByteSizeLimit:      "64b",
		TickerDuration:     5 * time.Second,
		MaxInFlightBatches: 1,
		MaxBufferedBytes:   "200b",
	}
	mgr := NewManager(cfg, w, tracker, nil, nil, nil, nil)
	defer func() { _ = mgr.Close(context.Background()) }()

	// First big action exceeds MaxBufferedBytes and stays in-flight blocked on blockCh.
	s1 := tracker.Register(func() error { return nil })
	require.NoError(t, mgr.Add(context.Background(), clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "t1", Values: map[string]any{"data": string(make([]byte, 220))},
	}, s1, pq.LSN(1), false))

	// Second Add must block until backpressure releases or timeout triggers.
	waitCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	s2 := tracker.Register(func() error { return nil })
	err := mgr.Add(waitCtx, clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "t1", Values: map[string]any{"id": 2},
	}, s2, pq.LSN(2), false)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Unblock writer and verify Add succeeds now.
	close(blockCh)
	require.NoError(t, mgr.FlushAll(context.Background()))
	require.NoError(t, mgr.Add(context.Background(), clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "t1", Values: map[string]any{"id": 2},
	}, s2, pq.LSN(2), false))
	require.NoError(t, mgr.FlushAll(context.Background()))
	assert.Equal(t, 2, w.totalRows())
}

func TestManager_FatalErrorCallback(t *testing.T) {
	boom := errors.New("permanent type mismatch")
	w := &stubWriter{failErr: boom}
	tracker := chcdc.NewAckTracker()

	var fatal atomic.Value
	cfg := config.BatchConfig{
		SizeLimit:          1,
		SnapshotSizeLimit:  1,
		ByteSizeLimit:      "1mb",
		TickerDuration:     time.Second,
		MaxInFlightBatches: 1,
		MaxBufferedBytes:   "4mb",
	}
	mgr := NewManager(cfg, w, tracker, nil, nil, func(err error) {
		fatal.Store(err)
	}, nil)

	s1 := tracker.Register(func() error {
		t.Fatal("must not ack failed batch")
		return nil
	})
	err := mgr.Add(context.Background(), clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "t1", Values: map[string]any{"id": 1},
	}, s1, pq.LSN(1), true)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, boom, fatal.Load())
	assert.Equal(t, uint64(1), tracker.Pending())
}

type fakeDLQBatch struct {
	rows [][]any
}

func (b *fakeDLQBatch) Abort() error { return nil }
func (b *fakeDLQBatch) Append(v ...any) error {
	b.rows = append(b.rows, append([]any(nil), v...))
	return nil
}
func (b *fakeDLQBatch) AppendStruct(any) error        { return nil }
func (b *fakeDLQBatch) Column(int) driver.BatchColumn { return nil }
func (b *fakeDLQBatch) Flush() error                  { return nil }
func (b *fakeDLQBatch) Send() error                   { return nil }
func (b *fakeDLQBatch) IsSent() bool                  { return true }
func (b *fakeDLQBatch) Rows() int                     { return len(b.rows) }
func (b *fakeDLQBatch) Columns() []column.Interface   { return nil }

type fakeDLQClient struct {
	mu      sync.Mutex
	batches []*fakeDLQBatch
}

func (c *fakeDLQClient) Ping(context.Context) error                                 { return nil }
func (c *fakeDLQClient) Query(context.Context, string, ...any) (driver.Rows, error) { return nil, nil }
func (c *fakeDLQClient) Exec(context.Context, string, ...any) error                 { return nil }
func (c *fakeDLQClient) Close() error                                               { return nil }
func (c *fakeDLQClient) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	b := &fakeDLQBatch{}
	c.mu.Lock()
	c.batches = append(c.batches, b)
	c.mu.Unlock()
	return b, nil
}

func TestManager_DLQAndMetrics(t *testing.T) {
	boom := errors.New("type mismatch")
	w := &stubWriter{failErr: boom}
	tracker := chcdc.NewAckTracker()
	m := metric.New()

	var chCfg config.ClickHouseConfig
	chCfg.Addresses = []string{"127.0.0.1:9000"}
	chCfg.Database = "analytics"
	chCfg.DLQ = config.DLQConfig{Enabled: true, Database: "analytics", Table: "cdc_dlq"}
	chCfg.Retry.OnPermanentError = config.PermanentErrorDLQ
	chCfg.SetDefault()

	dlqCli := &fakeDLQClient{}
	dlqW := writer.NewDLQWriter(dlqCli, chCfg, m, nil)

	var fatal atomic.Value
	cfg := config.BatchConfig{
		SizeLimit:          1,
		SnapshotSizeLimit:  1,
		ByteSizeLimit:      "1mb",
		TickerDuration:     time.Second,
		MaxInFlightBatches: 1,
		MaxBufferedBytes:   "4mb",
	}
	mgr := NewManager(cfg, w, tracker, nil, nil, func(err error) {
		fatal.Store(err)
	}, nil)
	mgr.SetMetrics(m)
	mgr.SetDLQ(dlqW, config.PermanentErrorDLQ)

	var acked atomic.Bool
	s1 := tracker.Register(func() error { acked.Store(true); return nil })
	err := mgr.Add(context.Background(), clickhouse.Action{
		Type:      clickhouse.ActionInsert,
		Database:  "analytics",
		Table:     "orders",
		Operation: "c",
		EventTime: time.Now().UTC().Add(-50 * time.Millisecond),
		Values:    map[string]any{"id": int64(7)},
	}, s1, pq.LSN(77), true)

	require.NoError(t, err)
	assert.Nil(t, fatal.Load())
	assert.True(t, acked.Load())
	assert.Equal(t, uint64(0), tracker.Pending())
	require.Len(t, dlqCli.batches, 1)
	require.Len(t, dlqCli.batches[0].rows, 1)

	assert.Equal(t, float64(1), testutil.ToFloat64(m.PermanentErrorsTotal.WithLabelValues("analytics", "orders", "write_error")))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.DLQRowsTotal.WithLabelValues("analytics", "orders")))
}

// The writer derives the dedup token from Batch.Snapshot, so a batch of
// snapshot rows must say so and a batch of WAL rows must not.
func TestManager_MarksSnapshotBatches(t *testing.T) {
	w := &stubWriter{}
	cfg := config.BatchConfig{}
	cfg.SetDefault()
	cfg.SnapshotSizeLimit = 2
	mgr := NewManager(cfg, w, chcdc.NewAckTracker(), nil, nil, nil, nil)
	ctx := context.Background()

	for i := range 2 {
		require.NoError(t, mgr.Add(ctx, clickhouse.Action{
			Type: clickhouse.ActionInsert, Database: "db", Table: "snap", Values: map[string]any{"id": i},
		}, 0, pq.LSN(500), true))
	}
	require.NoError(t, mgr.Add(ctx, clickhouse.Action{
		Type: clickhouse.ActionInsert, Database: "db", Table: "wal", Values: map[string]any{"id": 1},
	}, 1, pq.LSN(600), false))
	require.NoError(t, mgr.FlushAll(ctx))

	w.mu.Lock()
	defer w.mu.Unlock()
	require.Len(t, w.batches, 2)
	for _, b := range w.batches {
		assert.Equal(t, b.Table == "snap", b.Snapshot, "table %s", b.Table)
	}
}
