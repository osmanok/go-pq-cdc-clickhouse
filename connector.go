package clickhousecdc

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/batch"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
	"github.com/prometheus/client_golang/prometheus"
)

// Connector streams PostgreSQL snapshots and WAL replication events into ClickHouse.
type Connector interface {
	Start(ctx context.Context) error
	WaitUntilReady(ctx context.Context) error
	Flush(ctx context.Context) error
	Close() error
	GetConfig() *config.Config
	SetMetricCollectors(collectors ...prometheus.Collector)
}

type connector struct {
	cfg             *config.Config
	cdcConnector    cdc.Connector
	client          clickhouse.Client
	ownsClient      bool
	writer          writer.Writer
	dlqWriter       *writer.DLQWriter
	schemaInspector *clickhouse.SchemaInspector
	batchManager    *batch.Manager
	schemaCache     *chcdc.SchemaCache
	ackTracker      *chcdc.AckTracker
	mapper          chcdc.Mapper
	responseHandler clickhouse.ResponseHandler
	errorHandler    batch.ErrorHandler
	metrics         *metric.Metrics
	logger          logger.Logger

	runMu     sync.RWMutex
	runCtx    context.Context
	runCancel context.CancelFunc

	fatalOnce sync.Once
	fatalCh   chan struct{}
	fatalMu   sync.Mutex
	fatalErr  error
	hasFatal  atomic.Bool

	snapshotDropOnce sync.Once
	closeOnce        sync.Once

	// Spill: nil when disabled. spillIdle reports whether the circuit is
	// closed and the queue is empty.
	spillBreaker *spill.Breaker
	spillDrainer *spill.Drainer
	spillIdle    func(context.Context) (bool, error)

	// pkLookup reads a table's primary key (pg_index); pkByOID caches it for
	// REPLICA IDENTITY FULL relations without a configured primaryKey.
	pkLookup func(ctx context.Context, schema, table string) ([]string, error)
	pkMu     sync.Mutex
	pkByOID  map[uint32][]string
}

// refreshPrimaryKey looks up the real primary key of a REPLICA IDENTITY FULL
// relation, whose flags mark every column as a key. It runs once per
// Relation message, which PostgreSQL sends before a table's first change
// and after a schema change.
func (c *connector) refreshPrimaryKey(ctx context.Context, rel *format.Relation) error {
	c.pkMu.Lock()
	delete(c.pkByOID, rel.OID)
	c.pkMu.Unlock()
	if rel.ReplicaID != chcdc.ReplicaIdentityFull || c.pkLookup == nil {
		return nil
	}
	if rule, ok := c.cfg.ClickHouse.ResolveTableRule(rel.Namespace, rel.Name); !ok || len(rule.PrimaryKey) > 0 {
		return nil
	}
	pks, err := c.pkLookup(ctx, rel.Namespace, rel.Name)
	if err != nil {
		return fmt.Errorf("look up primary key of %s.%s: %w", rel.Namespace, rel.Name, err)
	}
	c.pkMu.Lock()
	if c.pkByOID == nil {
		c.pkByOID = map[uint32][]string{}
	}
	c.pkByOID[rel.OID] = pks
	c.pkMu.Unlock()
	return nil
}

func (c *connector) primaryKey(oid uint32) []string {
	c.pkMu.Lock()
	defer c.pkMu.Unlock()
	return c.pkByOID[oid]
}

// lookupPrimaryKey reads a table's primary-key columns from pg_index.
func lookupPrimaryKey(dsn string) func(ctx context.Context, schema, table string) ([]string, error) {
	return func(ctx context.Context, schema, table string) ([]string, error) {
		info, err := clickhouse.IntrospectPGTable(ctx, dsn, schema, table)
		if err != nil {
			return nil, err
		}
		var pks []string
		for _, col := range info.Columns {
			if col.IsPrimaryKey {
				pks = append(pks, col.Name)
			}
		}
		return pks, nil
	}
}

// ErrTruncateWhileSpilling stops the connector when a TRUNCATE arrives while
// the spill circuit is open or the queue still holds messages: a TRUNCATE is
// not versioned, so rows replayed from the queue after it would reappear.
var ErrTruncateWhileSpilling = errors.New("TRUNCATE received while spilling (circuit open or spill queue not empty); " +
	"rows replayed after it would reappear. Restart once ClickHouse is back and the queue has drained; " +
	"the TRUNCATE was not acknowledged and is received again")

var (
	// ErrSpillQueueRequired is returned when clickhouse.spill.enabled is true
	// and no queue was passed with WithSpillQueue.
	ErrSpillQueueRequired = errors.New("clickhouse.spill.enabled requires a queue passed with WithSpillQueue; spill is library-only and not supported by the CLI")
	// ErrSpillNotEnabled is returned when a queue was passed with
	// WithSpillQueue but clickhouse.spill.enabled is false.
	ErrSpillNotEnabled = errors.New("a spill queue was passed with WithSpillQueue but clickhouse.spill.enabled is false")
)

// checkSpillOption refuses a spill configuration and queue option that
// disagree, so spill is never silently on or silently off.
func checkSpillOption(cfg config.SpillConfig, q spill.Queue) error {
	switch {
	case cfg.Enabled && q == nil:
		return ErrSpillQueueRequired
	case !cfg.Enabled && q != nil:
		return ErrSpillNotEnabled
	default:
		return nil
	}
}

// NewConnectorWithConfigFile reads a YAML or JSON configuration file and creates a Connector.
func NewConnectorWithConfigFile(ctx context.Context, path string, mapper chcdc.Mapper, opts ...Option) (Connector, error) {
	cfg, err := config.ReadConfigFile(path)
	if err != nil {
		return nil, err
	}
	return NewConnector(ctx, cfg, mapper, opts...)
}

// NewConnector validates cfg, initializes the ClickHouse client, batcher, and underlying
// go-pq-cdc connector, and returns a ready-to-start Connector.
func NewConnector(ctx context.Context, cfg config.Config, mapper chcdc.Mapper, opts ...Option) (Connector, error) {
	cfg.SetDefault()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config validation: %w", err)
	}

	var opt options
	for _, fn := range opts {
		if fn != nil {
			fn(&opt)
		}
	}
	if err := checkSpillOption(cfg.ClickHouse.Spill, opt.spillQueue); err != nil {
		return nil, err
	}

	log := opt.logger
	if log == nil {
		log = cfg.CDC.Logger.Logger
	}
	if log == nil {
		log = logger.NewSlog(cfg.CDC.Logger.LogLevel)
	}
	cfg.CDC.Logger.Logger = log

	cfg.Print()

	client := opt.client
	ownsClient := false
	if client == nil {
		var err error
		client, err = clickhouse.NewClient(ctx, cfg.ClickHouse)
		if err != nil {
			return nil, err
		}
		ownsClient = true
	}

	respHandler := opt.responseHandler
	if respHandler == nil {
		respHandler = clickhouse.NewDefaultResponseHandler(log)
	}

	m := opt.metrics
	if m == nil {
		m = metric.New()
	}

	if mapper == nil {
		mapper = chcdc.DefaultMapperWithMetrics(&cfg.ClickHouse, log, m)
	}

	inspector := clickhouse.NewSchemaInspector(client)

	conn := &connector{
		cfg:             &cfg,
		client:          client,
		ownsClient:      ownsClient,
		schemaInspector: inspector,
		schemaCache:     chcdc.NewSchemaCache(),
		ackTracker:      chcdc.NewAckTracker(),
		mapper:          mapper,
		responseHandler: respHandler,
		errorHandler:    opt.errorHandler,
		metrics:         m,
		logger:          log,
		fatalCh:         make(chan struct{}),
		runCtx:          ctx,
		pkLookup:        lookupPrimaryKey(cfg.CDC.DSN()),
	}

	// One writer for both protocols: the client already speaks native or HTTP.
	w := writer.NewNativeWriter(client, inspector, cfg.ClickHouse, cfg.CDC.Slot.Name, log)
	w.SetMetrics(m)
	conn.writer = w
	conn.batchManager = batch.NewManager(
		cfg.ClickHouse.Batch,
		w,
		conn.ackTracker,
		respHandler,
		opt.errorHandler,
		conn.recordFatal,
		log,
	)
	conn.batchManager.SetMetrics(m)

	if err := ensureAutoCreatedTables(ctx, client, cfg); err != nil {
		if ownsClient {
			_ = client.Close()
		}
		return nil, err
	}

	if cfg.ClickHouse.DLQ.Enabled {
		dlq := writer.NewDLQWriter(client, cfg.ClickHouse, m, log)
		if err := dlq.EnsureTable(ctx); err != nil {
			if ownsClient {
				_ = client.Close()
			}
			return nil, err
		}
		conn.dlqWriter = dlq
		conn.batchManager.SetDLQ(dlq, cfg.ClickHouse.Retry.OnPermanentError)
	}

	if opt.spillQueue != nil {
		if err := conn.enableSpill(opt.spillQueue, w); err != nil {
			if ownsClient {
				_ = client.Close()
			}
			return nil, err
		}
	}

	cdcConn, err := cdc.NewConnector(ctx, cfg.CDC, conn.listener)
	if err != nil {
		if ownsClient {
			_ = client.Close()
		}
		return nil, fmt.Errorf("create pq cdc connector: %w", err)
	}
	cdcConn.SetMetricCollectors(m.Collectors()...)
	conn.cdcConnector = cdcConn

	return conn, nil
}

// enableSpill wires the spill circuit, spiller and drainer around w.
func (c *connector) enableSpill(q spill.Queue, w *writer.NativeWriter) error {
	s := c.cfg.ClickHouse.Spill
	codec, err := spill.NewCodec(spill.CodecConfig{
		SlotName:        c.cfg.CDC.Slot.Name,
		MaxMessageBytes: s.MaxMessageBytes,
		TargetAllowed:   c.cfg.ClickHouse.SpillTargetAllowed,
	})
	if err != nil {
		return err
	}
	c.spillBreaker = spill.NewBreaker(s.After, time.Now, func(open bool) {
		c.metrics.SetSpillCircuitOpen(open)
		if open {
			c.logger.Warn("spill circuit opened: ClickHouse writes failing; batches now go to the spill queue", "after", s.After.String())
		} else {
			c.logger.Info("spill circuit closed: ClickHouse is reachable; draining the spill queue")
		}
	})
	c.spillDrainer = spill.NewDrainer(spill.DrainerConfig{
		Codec: codec, Queue: q, Writer: w, Breaker: c.spillBreaker, Metrics: c.metrics, Log: c.logger,
		Concurrency: s.Drain.Concurrency,
		Wait:        time.Duration(s.Drain.WaitTimeSeconds) * time.Second,
		Visibility:  s.VisibilityTimeout,
	})
	// A frozen ClickHouse makes a write hang rather than fail; bounding each
	// attempt by readTimeout turns that hang into a failure the circuit sees.
	w.SetRetryGate(c.spillBreaker, c.cfg.ClickHouse.ReadTimeout)
	c.batchManager.SetSpill(spill.NewSpiller(codec, q, c.spillBreaker, c.metrics, c.logger))
	c.spillIdle = c.spillDrainer.Idle
	return nil
}

// Start runs the CDC connector (snapshot and/or replication stream) until ctx is cancelled,
// snapshot_only finishes, Close is called, or a fatal error occurs.
func (c *connector) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	c.runMu.Lock()
	c.runCtx = runCtx
	c.runCancel = cancel
	c.runMu.Unlock()
	defer cancel()

	c.batchManager.StartTicker(runCtx)

	var spillWG sync.WaitGroup
	if c.spillBreaker != nil {
		spillWG.Go(func() { c.spillBreaker.RunProbe(runCtx, c.cfg.ClickHouse.Spill.ProbeInterval, c.client.Ping) })
		spillWG.Go(func() { c.spillDrainer.Run(runCtx) })
	}

	stopWatcher := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-runCtx.Done():
			c.cdcConnector.Close()
		case <-c.fatalCh:
			c.cdcConnector.Close()
		case <-stopWatcher:
		}
	}()

	c.cdcConnector.Start(runCtx)

	close(stopWatcher)
	<-watcherDone

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer flushCancel()
	flushErr := c.batchManager.Close(flushCtx)
	cancel()
	spillWG.Wait()

	if fatalErr := c.getFatalError(); fatalErr != nil {
		return fatalErr
	}
	return flushErr
}

// WaitUntilReady blocks until the underlying PostgreSQL replication stream is active.
func (c *connector) WaitUntilReady(ctx context.Context) error {
	return c.cdcConnector.WaitUntilReady(ctx)
}

// Flush synchronously flushes all buffered ClickHouse batches and waits for in-flight writes.
func (c *connector) Flush(ctx context.Context) error {
	return c.batchManager.FlushAll(ctx)
}

// Close gracefully flushes pending batches, closes the PostgreSQL CDC connector,
// and closes the ClickHouse client.
func (c *connector) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		preFlushCtx, preCancel := context.WithTimeout(context.Background(), 15*time.Second)
		preErr := c.batchManager.FlushAll(preFlushCtx)
		preCancel()

		c.runMu.RLock()
		cancel := c.runCancel
		c.runMu.RUnlock()
		if cancel != nil {
			cancel()
		}

		if c.cdcConnector != nil {
			c.cdcConnector.Close()
		}

		finalFlushCtx, finalCancel := context.WithTimeout(context.Background(), 15*time.Second)
		finalErr := c.batchManager.Close(finalFlushCtx)
		finalCancel()

		var writerErr, clientErr error
		if c.writer != nil {
			writerErr = c.writer.Close()
		}
		if c.ownsClient && c.client != nil {
			clientErr = c.client.Close()
		}

		closeErr = errors.Join(preErr, finalErr, writerErr, clientErr)
	})
	return closeErr
}

// GetConfig returns the effective connector configuration.
func (c *connector) GetConfig() *config.Config {
	return c.cfg
}

// SetMetricCollectors registers additional Prometheus collectors onto go-pq-cdc's registry.
func (c *connector) SetMetricCollectors(collectors ...prometheus.Collector) {
	if c.cdcConnector != nil {
		c.cdcConnector.SetMetricCollectors(collectors...)
	}
}

func (c *connector) listener(lCtx *replication.ListenerContext) {
	if lCtx == nil {
		return
	}
	if c.hasFatal.Load() {
		c.dropAfterFatal(lCtx.Message)
		return
	}

	ctx := lCtx.Context
	if ctx == nil {
		c.runMu.RLock()
		ctx = c.runCtx
		c.runMu.RUnlock()
		if ctx == nil {
			ctx = context.Background()
		}
	}

	if snap, ok := lCtx.Message.(*format.Snapshot); ok {
		c.handleSnapshot(ctx, snap)
		return
	}

	seq := c.ackTracker.Register(lCtx.Ack)

	switch m := lCtx.Message.(type) {
	case *format.Relation:
		c.schemaCache.Put(m)
		if err := c.refreshPrimaryKey(ctx, m); err != nil {
			c.handleMappingError(ctx, err, &chcdc.Message{Operation: "schema", Schema: m.Namespace, Table: m.Name, Relation: m}, seq, false)
			return
		}
		if mode := c.cfg.ClickHouse.SchemaEvolution.Mode; mode != "" && mode != config.SchemaEvolutionIgnore {
			if rule, ok := c.cfg.ClickHouse.ResolveTableRule(m.Namespace, m.Name); ok {
				if err := clickhouse.HandleRelationSchemaEvolution(ctx, c.schemaInspector, c.client, m, rule, c.cfg.ClickHouse); err != nil {
					c.handleMappingError(ctx, err, &chcdc.Message{
						Operation: "schema",
						Schema:    m.Namespace,
						Table:     m.Name,
						Relation:  m,
					}, seq, false)
					return
				}
			}
		}
		_ = c.ackTracker.MarkDone(seq)
		c.metrics.SetAckWatermarkLag(c.ackTracker.Pending())

	case *format.Insert:
		rel, _ := c.schemaCache.GetByOID(m.OID)
		msg := &chcdc.Message{
			Operation:  chcdc.OperationInsert,
			Schema:     m.TableNamespace,
			Table:      m.TableName,
			EventTime:  m.MessageTime,
			LSN:        m.LSN,
			CommitLSN:  lCtx.CommitLSN,
			XID:        resolveXID(m.XID, lCtx.Xid),
			Relation:   rel,
			NewData:    m.Decoded,
			RawMessage: m,
		}
		c.dispatchEvent(ctx, msg, seq)

	case *format.Update:
		rel, _ := c.schemaCache.GetByOID(m.OID)
		msg := &chcdc.Message{
			Operation:             chcdc.OperationUpdate,
			Schema:                m.TableNamespace,
			Table:                 m.TableName,
			EventTime:             m.MessageTime,
			LSN:                   m.LSN,
			CommitLSN:             lCtx.CommitLSN,
			XID:                   resolveXID(m.XID, lCtx.Xid),
			Relation:              rel,
			PrimaryKey:            c.primaryKey(m.OID),
			NewData:               m.NewDecoded,
			OldData:               m.OldDecoded,
			UnchangedToastColumns: m.UnchangedToastColumns,
			RawMessage:            m,
		}
		c.dispatchEvent(ctx, msg, seq)

	case *format.Delete:
		rel, _ := c.schemaCache.GetByOID(m.OID)
		msg := &chcdc.Message{
			Operation:  chcdc.OperationDelete,
			Schema:     m.TableNamespace,
			Table:      m.TableName,
			EventTime:  m.MessageTime,
			LSN:        m.LSN,
			CommitLSN:  lCtx.CommitLSN,
			XID:        resolveXID(m.XID, lCtx.Xid),
			Relation:   rel,
			OldData:    m.OldDecoded,
			RawMessage: m,
		}
		c.dispatchEvent(ctx, msg, seq)

	case *format.Truncate:
		msg := &chcdc.Message{
			Operation:         chcdc.OperationTruncate,
			EventTime:         m.MessageTime,
			CommitLSN:         lCtx.CommitLSN,
			XID:               resolveXID(m.XID, lCtx.Xid),
			TruncateCascade:   m.Cascade,
			TruncateRelations: m.Relations,
			RawMessage:        m,
		}
		c.dispatchEvent(ctx, msg, seq)

	default:
		_ = c.ackTracker.MarkDone(seq)
	}
}

// dropAfterFatal discards a message that arrives after a fatal error. A WAL
// message is safe to drop: it stays un-acked and PostgreSQL redelivers it. A
// snapshot row is not, because go-pq-cdc marks its chunk completed regardless
// of the listener, so it is counted and logged for the operator.
func (c *connector) dropAfterFatal(msg any) {
	snap, ok := msg.(*format.Snapshot)
	if !ok || snap.EventType != format.SnapshotEventTypeData {
		return
	}
	c.metrics.IncSnapshotRowDropped(snap.Schema, snap.Table)
	c.snapshotDropOnce.Do(func() {
		c.logger.Error("snapshot rows are being discarded after a fatal error; the snapshot is incomplete and must be re-run",
			"schema", snap.Schema,
			"table", snap.Table,
			"error", c.getFatalError(),
		)
	})
}

func (c *connector) handleSnapshot(ctx context.Context, snap *format.Snapshot) {
	if snap == nil {
		return
	}
	switch snap.EventType {
	case format.SnapshotEventTypeBegin:
		return
	case format.SnapshotEventTypeEnd:
		if err := c.batchManager.FlushAll(ctx); err != nil {
			// go-pq-cdc has already marked the snapshot job completed, so a
			// restart will not re-read these rows.
			c.logger.Error("final snapshot flush failed; the snapshot is incomplete and must be re-run",
				"lsn", snap.LSN.String(),
				"error", err,
			)
			c.recordFatal(err)
		}
		return
	case format.SnapshotEventTypeData:
		rel, _ := c.schemaCache.GetByTable(snap.Schema, snap.Table)
		msg := &chcdc.Message{
			Operation:  chcdc.OperationSnapshot,
			Schema:     snap.Schema,
			Table:      snap.Table,
			EventTime:  snap.ServerTime,
			LSN:        snap.LSN,
			Relation:   rel,
			NewData:    snap.Data,
			RawMessage: snap,
		}
		actions, err := c.mapper(msg)
		if err != nil {
			c.handleMappingError(ctx, err, msg, 0, true)
			return
		}
		for _, action := range actions {
			if action.Type == clickhouse.ActionTruncate {
				continue
			}
			c.resolveActionTarget(&action, snap.Schema, snap.Table)
			if err := c.batchManager.Add(ctx, action, 0, snap.LSN, true); err != nil {
				if !errors.Is(err, context.Canceled) {
					c.recordFatal(err)
				}
				return
			}
		}
	}
}

func (c *connector) dispatchEvent(ctx context.Context, msg *chcdc.Message, seq uint64) {
	actions, err := c.mapper(msg)
	if err != nil {
		c.handleMappingError(ctx, err, msg, seq, false)
		return
	}
	if len(actions) == 0 {
		_ = c.ackTracker.MarkDone(seq)
		c.metrics.SetAckWatermarkLag(c.ackTracker.Pending())
		return
	}
	if len(actions) > 1 {
		_ = c.ackTracker.SetParts(seq, len(actions))
	}

	for _, action := range actions {
		c.resolveActionTarget(&action, msg.Schema, msg.Table)
		switch action.Type {
		case clickhouse.ActionTruncate:
			if err := c.batchManager.FlushTable(ctx, action.Database, action.Table); err != nil {
				if !errors.Is(err, context.Canceled) {
					c.recordFatal(err)
				}
				return
			}
			if c.spillIdle != nil {
				if idle, err := c.spillIdle(ctx); err != nil || !idle {
					c.recordFatal(errors.Join(fmt.Errorf("%w: %s.%s", ErrTruncateWhileSpilling, action.Database, action.Table), err))
					return
				}
			}
			if err := c.writer.TruncateTable(ctx, action.Database, action.Table); err != nil {
				if errors.Is(err, writer.ErrCircuitOpen) {
					c.recordFatal(fmt.Errorf("%w: %s.%s: %w", ErrTruncateWhileSpilling, action.Database, action.Table, err))
					return
				}
				// A handled failure retires this part only; the remaining
				// tables of the same TRUNCATE must still run so the
				// sequence can complete.
				if !c.handleMappingError(ctx, err, msg, seq, false) {
					return
				}
				continue
			}
			_ = c.ackTracker.MarkDone(seq)
			c.metrics.SetAckWatermarkLag(c.ackTracker.Pending())
		default:
			if err := c.batchManager.Add(ctx, action, seq, msg.LSN, false); err != nil {
				if !errors.Is(err, context.Canceled) {
					c.recordFatal(err)
				}
				return
			}
		}
	}
}

func (c *connector) resolveTargetNames(schema, table string) (string, string) {
	if rule, ok := c.cfg.ClickHouse.ResolveTableRule(schema, table); ok {
		db := rule.Database
		if db == "" {
			db = c.cfg.ClickHouse.Database
		}
		tbl := rule.Table
		if tbl == "" {
			tbl = table
		}
		return db, tbl
	}
	return c.cfg.ClickHouse.Database, table
}

func (c *connector) resolveActionTarget(action *clickhouse.Action, schema, table string) {
	if action.Database != "" && action.Table != "" {
		return
	}
	db, tbl := c.resolveTargetNames(schema, table)
	if action.Database == "" {
		action.Database = db
	}
	if action.Table == "" {
		action.Table = tbl
	}
}

// handleMappingError routes err to the error handler or the DLQ. It returns true
// when one of them accepted the error (and one part of seq was marked done),
// false when the error was recorded as fatal.
func (c *connector) handleMappingError(ctx context.Context, err error, msg *chcdc.Message, seq uint64, isSnapshot bool) bool {
	targetDB, targetTable := c.resolveTargetNames(msg.Schema, msg.Table)
	c.metrics.IncPermanentError(targetDB, targetTable, "mapping_error")

	res := &clickhouse.BatchResult{
		Database: targetDB,
		Table:    targetTable,
		FirstLSN: msg.LSN,
		LastLSN:  msg.LSN,
	}
	if c.responseHandler != nil {
		c.responseHandler.OnError(ctx, res, err)
	}
	if c.errorHandler != nil {
		if handled := c.errorHandler(ctx, err, &clickhouse.Batch{
			Database: targetDB,
			Table:    targetTable,
			FirstLSN: msg.LSN,
			LastLSN:  msg.LSN,
		}); handled == nil {
			if !isSnapshot && seq > 0 {
				_ = c.ackTracker.MarkDone(seq)
				c.metrics.SetAckWatermarkLag(c.ackTracker.Pending())
			}
			return true
		} else {
			err = handled
		}
	}

	if c.cfg.ClickHouse.Retry.OnPermanentError == config.PermanentErrorDLQ && c.dlqWriter != nil {
		payload := msg.NewData
		if len(payload) == 0 {
			payload = msg.OldData
		}
		rec := writer.DLQRecord{
			SourceDatabase: msg.Schema,
			SourceTable:    msg.Table,
			TargetDatabase: targetDB,
			TargetTable:    targetTable,
			Operation:      string(msg.Operation),
			LSN:            uint64(msg.LSN),
			ErrorReason:    "mapping_error",
			ErrorMessage:   err.Error(),
			Payload:        writer.SerializePayload(payload),
			FailedAt:       time.Now().UTC(),
		}
		if dlqErr := c.dlqWriter.WriteRecords(ctx, []writer.DLQRecord{rec}); dlqErr == nil {
			if !isSnapshot && seq > 0 {
				_ = c.ackTracker.MarkDone(seq)
				c.metrics.SetAckWatermarkLag(c.ackTracker.Pending())
			}
			return true
		} else {
			err = errors.Join(err, dlqErr)
		}
	}

	c.recordFatal(err)
	return false
}

func (c *connector) recordFatal(err error) {
	if err == nil {
		return
	}
	c.fatalOnce.Do(func() {
		c.fatalMu.Lock()
		c.fatalErr = err
		c.fatalMu.Unlock()
		c.hasFatal.Store(true)
		close(c.fatalCh)
	})
}

func (c *connector) getFatalError() error {
	c.fatalMu.Lock()
	defer c.fatalMu.Unlock()
	return c.fatalErr
}

func resolveXID(msgXID, ctxXID uint32) uint32 {
	if ctxXID != 0 {
		return ctxXID
	}
	return msgXID
}

func ensureAutoCreatedTables(ctx context.Context, client clickhouse.Client, cfg config.Config) error {
	if len(cfg.ClickHouse.TableMapping) == 0 {
		return nil
	}

	keys := make([]string, 0, len(cfg.ClickHouse.TableMapping))
	for k, rule := range cfg.ClickHouse.TableMapping {
		if rule.AutoCreateTable {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	for _, key := range keys {
		schema, table := splitSchemaTable(key)
		pgInfo, err := clickhouse.IntrospectPGTable(ctx, cfg.CDC.DSN(), schema, table)
		if err != nil {
			return fmt.Errorf("autoCreateTable introspect %s.%s: %w", schema, table, err)
		}
		rule, _ := cfg.ClickHouse.ResolveTableRule(schema, table)
		ddl := clickhouse.GenerateCreateTableDDL(clickhouse.CreateTableOptions{
			Database:        rule.Database,
			Table:           rule.Table,
			Cluster:         cfg.ClickHouse.Cluster,
			SyncMode:        rule.SyncMode,
			MetadataColumns: cfg.ClickHouse.MetadataColumns,
			Rule:            rule,
			Source:          pgInfo,
		})
		if err := client.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("autoCreateTable create %s.%s: %w", rule.Database, rule.Table, err)
		}
	}
	return nil
}

func splitSchemaTable(key string) (string, string) {
	if schema, table, ok := strings.Cut(key, "."); ok {
		if schema == "" {
			schema = "public"
		}
		return schema, table
	}
	return "public", key
}
