package clickhousecdc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/batch"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeWriter struct {
	mu        sync.Mutex
	batches   []*clickhouse.Batch
	truncates [][2]string
	// truncateErr fails TruncateTable for the given "db.table" keys.
	truncateErr map[string]error
}

func (w *fakeWriter) WriteBatch(_ context.Context, b *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	w.mu.Lock()
	w.batches = append(w.batches, b)
	w.mu.Unlock()
	return &clickhouse.BatchResult{
		Database: b.Database,
		Table:    b.Table,
		RowCount: len(b.Actions),
		ByteSize: b.ByteSize,
	}, nil
}

func (w *fakeWriter) TruncateTable(_ context.Context, db, table string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.truncateErr[db+"."+table]; err != nil {
		return err
	}
	w.truncates = append(w.truncates, [2]string{db, table})
	return nil
}

func (w *fakeWriter) Close() error { return nil }

func newTestConnector(t *testing.T, chCfg config.ClickHouseConfig) (*connector, *fakeWriter) {
	t.Helper()
	chCfg.Addresses = []string{"127.0.0.1:9000"}
	chCfg.Database = "analytics"
	chCfg.SetDefault()

	fw := &fakeWriter{}
	log := logger.NewSlog(0)
	tracker := chcdc.NewAckTracker()
	m := metric.New()

	c := &connector{
		cfg:             &config.Config{ClickHouse: chCfg},
		writer:          fw,
		schemaCache:     chcdc.NewSchemaCache(),
		ackTracker:      tracker,
		mapper:          chcdc.DefaultMapperWithMetrics(&chCfg, log, m),
		responseHandler: clickhouse.NewDefaultResponseHandler(log),
		metrics:         m,
		logger:          log,
		fatalCh:         make(chan struct{}),
		runCtx:          context.Background(),
	}
	c.batchManager = batch.NewManager(
		chCfg.Batch,
		fw,
		tracker,
		c.responseHandler,
		nil,
		c.recordFatal,
		log,
	)
	c.batchManager.SetMetrics(m)
	return c, fw
}

func TestConnectorListener_SnapshotNilContextAndCDCFlow(t *testing.T) {
	chCfg := config.ClickHouseConfig{
		Batch: config.BatchConfig{
			SizeLimit:         100,
			SnapshotSizeLimit: 100,
			TickerDuration:    5 * time.Second,
		},
	}
	c, fw := newTestConnector(t, chCfg)

	// 1. Snapshot BEGIN -> DATA (with Context == nil like go-pq-cdc!) -> END
	c.listener(&replication.ListenerContext{
		Context: nil,
		Message: &format.Snapshot{EventType: format.SnapshotEventTypeBegin},
	})
	c.listener(&replication.ListenerContext{
		Context: nil,
		Message: &format.Snapshot{
			EventType: format.SnapshotEventTypeData,
			Schema:    "public",
			Table:     "users",
			LSN:       pq.LSN(50),
			Data:      map[string]any{"id": int64(1), "name": "Snap"},
		},
	})
	c.listener(&replication.ListenerContext{
		Context: nil,
		Message: &format.Snapshot{EventType: format.SnapshotEventTypeEnd},
	})

	require.Len(t, fw.batches, 1)
	assert.Equal(t, uint64(0), fw.batches[0].Actions[0].Version)

	// 2. Relation -> Insert -> PK Update -> Delete -> Flush -> Verify Ack order
	var ackOrder []int
	var mu sync.Mutex
	ackFn := func(n int) func() error {
		return func() error {
			mu.Lock()
			ackOrder = append(ackOrder, n)
			mu.Unlock()
			return nil
		}
	}

	rel := &format.Relation{
		OID:       10,
		Namespace: "public",
		Name:      "users",
		Columns:   []tuple.RelationColumn{{Name: "id", Flags: 1}, {Name: "name"}},
	}
	c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: ackFn(1)})
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Xid:     7,
		Message: &format.Insert{
			OID:            10,
			TableNamespace: "public",
			TableName:      "users",
			LSN:            pq.LSN(100),
			Decoded:        map[string]any{"id": int64(2), "name": "Bob"},
		},
		Ack: ackFn(2),
	})
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Xid:     8,
		Message: &format.Update{
			OID:            10,
			TableNamespace: "public",
			TableName:      "users",
			LSN:            pq.LSN(200),
			OldDecoded:     map[string]any{"id": int64(2), "name": "Bob"},
			NewDecoded:     map[string]any{"id": int64(3), "name": "Bob"},
		},
		Ack: ackFn(3),
	})

	require.NoError(t, c.Flush(context.Background()))
	assert.Equal(t, []int{1, 2, 3}, ackOrder)
	require.Len(t, fw.batches, 2)
	// Insert + 2 rows from PK update split = 3 actions
	assert.Len(t, fw.batches[1].Actions, 3)
	assert.False(t, c.hasFatal.Load())
}

func TestConnectorListener_TruncateBarrierAndToastFatal(t *testing.T) {
	chCfg := config.ClickHouseConfig{
		TruncatePolicy: config.TruncatePolicyTruncateTable,
		ToastPolicy:    config.ToastPolicyError,
		Batch: config.BatchConfig{
			SizeLimit:      100,
			TickerDuration: 5 * time.Second,
		},
	}
	c, fw := newTestConnector(t, chCfg)

	var truncAcked atomic.Bool
	rel := &format.Relation{OID: 10, Namespace: "public", Name: "users", Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}}}
	c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: func() error { return nil }})

	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Insert{OID: 10, TableNamespace: "public", TableName: "users", LSN: 10, Decoded: map[string]any{"id": int64(1)}},
		Ack:     func() error { return nil },
	})
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Truncate{Relations: []*format.Relation{rel}},
		Ack:     func() error { truncAcked.Store(true); return nil },
	})

	require.Len(t, fw.batches, 1, "buffered insert must flush before truncate")
	require.Equal(t, [][2]string{{"analytics", "users"}}, fw.truncates)
	assert.True(t, truncAcked.Load())

	// Unchanged TOAST column under ToastPolicyError triggers fatal error without acking
	var toastAcked atomic.Bool
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Update{
			OID:                   10,
			TableNamespace:        "public",
			TableName:             "users",
			LSN:                   20,
			NewDecoded:            map[string]any{"id": int64(1)},
			UnchangedToastColumns: []string{"bio"},
		},
		Ack: func() error { toastAcked.Store(true); return nil },
	})

	assert.False(t, toastAcked.Load())
	assert.True(t, c.hasFatal.Load())
	require.Error(t, c.getFatalError())
}

type stubDLQBatch struct {
	rows [][]any
}

func (b *stubDLQBatch) Abort() error { return nil }
func (b *stubDLQBatch) Append(v ...any) error {
	b.rows = append(b.rows, append([]any(nil), v...))
	return nil
}
func (b *stubDLQBatch) AppendStruct(any) error        { return nil }
func (b *stubDLQBatch) Column(int) driver.BatchColumn { return nil }
func (b *stubDLQBatch) Flush() error                  { return nil }
func (b *stubDLQBatch) Send() error                   { return nil }
func (b *stubDLQBatch) IsSent() bool                  { return true }
func (b *stubDLQBatch) Rows() int                     { return len(b.rows) }
func (b *stubDLQBatch) Columns() []column.Interface   { return nil }

type stubDLQClient struct {
	batches []*stubDLQBatch
}

func (s *stubDLQClient) Ping(context.Context) error                                 { return nil }
func (s *stubDLQClient) Query(context.Context, string, ...any) (driver.Rows, error) { return nil, nil }
func (s *stubDLQClient) Exec(context.Context, string, ...any) error                 { return nil }
func (s *stubDLQClient) Close() error                                               { return nil }
func (s *stubDLQClient) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	b := &stubDLQBatch{}
	s.batches = append(s.batches, b)
	return b, nil
}

func TestConnectorListener_MappingErrorRoutesToDLQAndAcks(t *testing.T) {
	chCfg := config.ClickHouseConfig{
		ToastPolicy: config.ToastPolicyError,
		DLQ:         config.DLQConfig{Enabled: true, Database: "analytics", Table: "cdc_dlq"},
		Retry:       config.RetryConfig{OnPermanentError: config.PermanentErrorDLQ},
		Batch:       config.BatchConfig{SizeLimit: 100, TickerDuration: 5 * time.Second},
	}
	c, _ := newTestConnector(t, chCfg)
	dlqCli := &stubDLQClient{}
	c.dlqWriter = writer.NewDLQWriter(dlqCli, c.cfg.ClickHouse, c.metrics, c.logger)
	c.batchManager.SetDLQ(c.dlqWriter, config.PermanentErrorDLQ)

	rel := &format.Relation{OID: 10, Namespace: "public", Name: "users", Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}, {Name: "bio"}}}
	c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: func() error { return nil }})

	var toastAcked atomic.Bool
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Update{
			OID:                   10,
			TableNamespace:        "public",
			TableName:             "users",
			LSN:                   20,
			NewDecoded:            map[string]any{"id": int64(1)},
			UnchangedToastColumns: []string{"bio"},
		},
		Ack: func() error { toastAcked.Store(true); return nil },
	})

	assert.False(t, c.hasFatal.Load())
	assert.True(t, toastAcked.Load())
	require.Len(t, dlqCli.batches, 1)
	require.Len(t, dlqCli.batches[0].rows, 1)
}

type schemaDriftRows struct {
	cols [][3]string
	idx  int
}

func (r *schemaDriftRows) Next() bool {
	if r.idx >= len(r.cols) {
		return false
	}
	r.idx++
	return true
}

func (r *schemaDriftRows) Scan(dest ...any) error {
	row := r.cols[r.idx-1]
	*(dest[0].(*string)) = row[0]
	*(dest[1].(*string)) = row[1]
	*(dest[2].(*string)) = row[2]
	return nil
}

func (r *schemaDriftRows) ScanStruct(any) error             { return nil }
func (r *schemaDriftRows) ColumnTypes() []driver.ColumnType { return nil }
func (r *schemaDriftRows) Totals(...any) error              { return nil }
func (r *schemaDriftRows) Columns() []string                { return nil }
func (r *schemaDriftRows) Close() error                     { return nil }
func (r *schemaDriftRows) Err() error                       { return nil }

type schemaDriftClient struct {
	cols        [][3]string
	execQueries []string
}

func (s *schemaDriftClient) Ping(context.Context) error { return nil }
func (s *schemaDriftClient) Close() error               { return nil }
func (s *schemaDriftClient) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return nil, nil
}
func (s *schemaDriftClient) Query(context.Context, string, ...any) (driver.Rows, error) {
	return &schemaDriftRows{cols: s.cols}, nil
}
func (s *schemaDriftClient) Exec(_ context.Context, query string, _ ...any) error {
	s.execQueries = append(s.execQueries, query)
	s.cols = append(s.cols, [3]string{"new_col", "Nullable(String)", ""})
	return nil
}

func TestConnectorListener_SchemaEvolution(t *testing.T) {
	t.Run("strict mode triggers fatal error on relation drift", func(t *testing.T) {
		chCfg := config.ClickHouseConfig{
			SchemaEvolution: config.SchemaEvolutionConfig{Mode: config.SchemaEvolutionStrict},
			Batch:           config.BatchConfig{SizeLimit: 10, TickerDuration: time.Second},
		}
		c, _ := newTestConnector(t, chCfg)
		cli := &schemaDriftClient{
			cols: [][3]string{{"id", "Int64", ""}, {"_version", "UInt64", ""}, {"_is_deleted", "UInt8", ""}},
		}
		c.client = cli
		c.schemaInspector = clickhouse.NewSchemaInspector(cli)

		var acked atomic.Bool
		c.listener(&replication.ListenerContext{
			Context: context.Background(),
			Message: &format.Relation{
				OID: 10, Namespace: "public", Name: "users",
				Columns: []tuple.RelationColumn{{Name: "id", DataType: 20, Flags: 1}, {Name: "new_col", DataType: 25}},
			},
			Ack: func() error { acked.Store(true); return nil },
		})

		assert.False(t, acked.Load())
		assert.True(t, c.hasFatal.Load())
		require.Error(t, c.getFatalError())
		assert.Contains(t, c.getFatalError().Error(), "schema drift (strict)")
	})

	t.Run("add_column alters ClickHouse and acks relation", func(t *testing.T) {
		chCfg := config.ClickHouseConfig{
			SchemaEvolution: config.SchemaEvolutionConfig{Mode: config.SchemaEvolutionAddColumn},
			Batch:           config.BatchConfig{SizeLimit: 10, TickerDuration: time.Second},
		}
		c, _ := newTestConnector(t, chCfg)
		cli := &schemaDriftClient{
			cols: [][3]string{{"id", "Int64", ""}, {"_version", "UInt64", ""}, {"_is_deleted", "UInt8", ""}},
		}
		c.client = cli
		c.schemaInspector = clickhouse.NewSchemaInspector(cli)

		var acked atomic.Bool
		c.listener(&replication.ListenerContext{
			Context: context.Background(),
			Message: &format.Relation{
				OID: 10, Namespace: "public", Name: "users",
				Columns: []tuple.RelationColumn{{Name: "id", DataType: 20, Flags: 1}, {Name: "new_col", DataType: 25}},
			},
			Ack: func() error { acked.Store(true); return nil },
		})

		assert.False(t, c.hasFatal.Load())
		assert.True(t, acked.Load())
		require.Len(t, cli.execQueries, 1)
		assert.Contains(t, cli.execQueries[0], "ADD COLUMN IF NOT EXISTS `new_col` Nullable(String)")
	})
}

// One TRUNCATE over two tables yields two actions on one ack sequence. When the
// first fails and the error handler accepts it, the second must still run and
// the sequence must be acked; returning early left its second part pending and
// stalled the watermark for good.
func TestConnectorListener_TruncateHandledErrorStillCompletesSequence(t *testing.T) {
	chCfg := config.ClickHouseConfig{
		TruncatePolicy: config.TruncatePolicyTruncateTable,
		Batch:          config.BatchConfig{SizeLimit: 100, TickerDuration: 5 * time.Second},
	}
	c, fw := newTestConnector(t, chCfg)
	fw.truncateErr = map[string]error{"analytics.users": errors.New("truncate refused")}
	var handled atomic.Int32
	c.errorHandler = func(context.Context, error, *clickhouse.Batch) error {
		handled.Add(1)
		return nil
	}

	users := &format.Relation{OID: 10, Namespace: "public", Name: "users"}
	orders := &format.Relation{OID: 11, Namespace: "public", Name: "orders"}
	var acked atomic.Bool
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Truncate{Relations: []*format.Relation{users, orders}},
		Ack:     func() error { acked.Store(true); return nil },
	})

	assert.Equal(t, int32(1), handled.Load())
	assert.Equal(t, [][2]string{{"analytics", "orders"}}, fw.truncates)
	assert.True(t, acked.Load(), "sequence must be acked once both parts are done")
	assert.Equal(t, uint64(0), c.ackTracker.Pending())
	assert.False(t, c.hasFatal.Load())
}

// go-pq-cdc marks a snapshot chunk completed whatever the listener does, so a
// snapshot row discarded after a fatal error is lost for good. It must at least
// be counted, so operators know the snapshot has to be re-run.
func TestConnectorListener_SnapshotRowAfterFatalIsCounted(t *testing.T) {
	c, fw := newTestConnector(t, config.ClickHouseConfig{
		Batch: config.BatchConfig{SizeLimit: 100, SnapshotSizeLimit: 100, TickerDuration: 5 * time.Second},
	})
	c.recordFatal(errors.New("clickhouse down"))

	c.listener(&replication.ListenerContext{Message: &format.Snapshot{
		EventType: format.SnapshotEventTypeData, Schema: "public", Table: "users", LSN: 50,
		Data: map[string]any{"id": int64(1)},
	}})

	assert.Empty(t, fw.batches)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.SnapshotRowsDropped.WithLabelValues("public", "users")), 0)
}

// Under REPLICA IDENTITY FULL the relation flags every column as a key, so
// the connector looks up the real primary key (pg_index) once per Relation
// message and the mapper splits only on a real key change.
func TestConnectorListener_ReplicaIdentityFullLooksUpThePrimaryKey(t *testing.T) {
	run := func(t *testing.T, rule config.TableRuleConfig, replicaID uint8, lookupErr error) (*connector, *fakeWriter, []string) {
		t.Helper()
		c, fw := newTestConnector(t, config.ClickHouseConfig{
			TableMapping: map[string]config.TableRuleConfig{"public.users": rule},
			Batch:        config.BatchConfig{SizeLimit: 100, TickerDuration: time.Hour},
		})
		var lookups []string
		c.pkLookup = func(_ context.Context, schema, table string) ([]string, error) {
			lookups = append(lookups, schema+"."+table)
			return []string{"id"}, lookupErr
		}
		rel := &format.Relation{OID: 10, Namespace: "public", Name: "users", ReplicaID: replicaID,
			Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}, {Name: "status", Flags: 1}}}
		c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: func() error { return nil }})
		c.listener(&replication.ListenerContext{
			Context: context.Background(),
			Message: &format.Update{OID: 10, TableNamespace: "public", TableName: "users", LSN: 20,
				OldDecoded: map[string]any{"id": int64(1), "status": "draft"},
				NewDecoded: map[string]any{"id": int64(1), "status": "paid"}},
			Ack: func() error { return nil },
		})
		if !c.hasFatal.Load() {
			require.NoError(t, c.batchManager.FlushAll(context.Background()))
		}
		return c, fw, lookups
	}
	rows := func(fw *fakeWriter) int {
		n := 0
		for _, b := range fw.batches {
			n += len(b.Actions)
		}
		return n
	}

	t.Run("FULL: one lookup, a non-key UPDATE is one row", func(t *testing.T) {
		_, fw, lookups := run(t, config.TableRuleConfig{Table: "users"}, 'f', nil)
		assert.Equal(t, []string{"public.users"}, lookups)
		assert.Equal(t, 1, rows(fw))
	})
	t.Run("DEFAULT identity: no lookup, flags are the key", func(t *testing.T) {
		_, fw, lookups := run(t, config.TableRuleConfig{Table: "users"}, 'd', nil)
		assert.Empty(t, lookups)
		assert.Equal(t, 2, rows(fw), "here the flags say status is part of the key")
	})
	t.Run("configured primaryKey: no lookup", func(t *testing.T) {
		_, fw, lookups := run(t, config.TableRuleConfig{Table: "users", PrimaryKey: []string{"id"}}, 'f', nil)
		assert.Empty(t, lookups)
		assert.Equal(t, 1, rows(fw))
	})
	t.Run("lookup failure is a mapping error", func(t *testing.T) {
		c, _, _ := run(t, config.TableRuleConfig{Table: "users"}, 'f', errors.New("connection refused"))
		require.True(t, c.hasFatal.Load())
		assert.Contains(t, c.getFatalError().Error(), "primary key")
	})
}
