package batch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
)

// ErrorHandler is an optional hook invoked when writing a batch fails permanently.
type ErrorHandler func(ctx context.Context, err error, batch *clickhouse.Batch) error

// Spiller sends batches to the spill queue while the spill circuit is open.
type Spiller interface {
	// Active reports whether the circuit is open.
	Active() bool
	// Spill returns nil only when every part of the batch was accepted.
	Spill(ctx context.Context, batch *clickhouse.Batch) error
}

const maxSpillBackoff = 30 * time.Second

// Manager buffers incoming ClickHouse actions per table, flushes by count, byte size,
// or ticker interval, enforces global memory backpressure, and advances AckTracker
// only after durable ClickHouse writes.
type Manager struct {
	cfg              config.BatchConfig
	byteSizeLimit    int64
	maxBufferedBytes int64
	writer           writer.Writer
	dlqWriter        *writer.DLQWriter
	onPermErr        config.PermanentErrorPolicy
	ackTracker       *chcdc.AckTracker
	responseHandler  clickhouse.ResponseHandler
	errorHandler     ErrorHandler
	onFatal          func(error)
	metrics          *metric.Metrics
	logger           logger.Logger

	mu      sync.Mutex
	buffers map[string]*tableBuffer

	bufferedBytes atomic.Int64
	freedCh       chan struct{}
	inFlightSem   chan struct{}
	wg            sync.WaitGroup

	tickerStop chan struct{}
	tickerDone chan struct{}
	startOnce  sync.Once
	closeOnce  sync.Once
	closed     atomic.Bool

	spill        Spiller
	spillBackoff time.Duration
}

// SetSpill enables spilling. Call it before Start.
func (m *Manager) SetSpill(s Spiller) {
	m.spill = s
	if m.spillBackoff == 0 {
		m.spillBackoff = 500 * time.Millisecond
	}
}

// write writes batch to ClickHouse, or to the spill queue while the spill
// circuit is open; spilled reports the latter. Without spill, and for
// snapshot batches, it is one WriteBatch call, as before. With spill, a
// retryable error is retried (or spilled once the circuit opens) and never
// reaches the permanent-error path; a failed send is retried with backoff
// while the batch's bytes stay buffered, so backpressure holds and nothing
// is acked or dropped.
func (m *Manager) write(ctx context.Context, batch *clickhouse.Batch) (res *clickhouse.BatchResult, spilled bool, err error) {
	if m.spill == nil || batch.Snapshot {
		res, err = m.writer.WriteBatch(ctx, batch)
		return res, false, err
	}
	spillable := true
	backoff := m.spillBackoff
	for {
		if spillable && m.spill.Active() {
			err = m.spill.Spill(ctx, batch)
			if err == nil {
				return nil, true, nil
			}
			spillable = !errors.Is(err, spill.ErrNotSpillable)
			if m.logger != nil {
				// The error names types and columns, never row values.
				m.logger.Warn("spill failed; retrying", "database", batch.Database, "table", batch.Table,
					"rows", len(batch.Actions), "firstLSN", batch.FirstLSN.String(), "lastLSN", batch.LastLSN.String(),
					"willRetryClickHouse", !spillable, "error", err)
			}
		} else {
			res, err = m.writer.WriteBatch(ctx, batch)
			circuitOpen := errors.Is(err, writer.ErrCircuitOpen)
			if err == nil || (!circuitOpen && !writer.IsRetryable(ctx, err)) {
				return res, false, err
			}
			if spillable && circuitOpen {
				continue // spill right away
			}
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, maxSpillBackoff)
	}
}

// NewManager creates a per-table batch Manager.
func NewManager(
	cfg config.BatchConfig,
	w writer.Writer,
	ackTracker *chcdc.AckTracker,
	responseHandler clickhouse.ResponseHandler,
	errorHandler ErrorHandler,
	onFatal func(error),
	log logger.Logger,
) *Manager {
	maxInFlight := cfg.MaxInFlightBatches
	if maxInFlight <= 0 {
		maxInFlight = 4
	}
	return &Manager{
		cfg:              cfg,
		byteSizeLimit:    cfg.ByteSizeLimitBytes(),
		maxBufferedBytes: cfg.MaxBufferedBytesValue(),
		writer:           w,
		ackTracker:       ackTracker,
		responseHandler:  responseHandler,
		errorHandler:     errorHandler,
		onFatal:          onFatal,
		logger:           log,
		buffers:          make(map[string]*tableBuffer),
		freedCh:          make(chan struct{}, 1),
		inFlightSem:      make(chan struct{}, maxInFlight),
		tickerStop:       make(chan struct{}),
		tickerDone:       make(chan struct{}),
	}
}

// SetMetrics attaches Prometheus metrics collectors to the batch Manager.
func (m *Manager) SetMetrics(metrics *metric.Metrics) {
	m.metrics = metrics
}

// SetDLQ configures the Dead Letter Queue writer and permanent error policy.
func (m *Manager) SetDLQ(dlq *writer.DLQWriter, policy config.PermanentErrorPolicy) {
	m.dlqWriter = dlq
	m.onPermErr = policy
}

// StartTicker launches the periodic flush loop for low-traffic tables.
func (m *Manager) StartTicker(ctx context.Context) {
	m.startOnce.Do(func() {
		interval := m.cfg.TickerDuration
		if interval <= 0 {
			interval = 2 * time.Second
		}
		checkEvery := interval / 2
		if checkEvery < 50*time.Millisecond {
			checkEvery = 50 * time.Millisecond
		}

		go func() {
			defer close(m.tickerDone)
			ticker := time.NewTicker(checkEvery)
			defer ticker.Stop()

			for {
				select {
				case <-m.tickerStop:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					m.flushExpired(ctx, interval)
				}
			}
		}()
	})
}

// Add appends an action to its target table buffer, applying memory backpressure
// if bufferedBytes >= maxBufferedBytes and triggering a flush when thresholds are met.
func (m *Manager) Add(ctx context.Context, action clickhouse.Action, seq uint64, lsn pq.LSN, isSnapshot bool) error {
	if m.closed.Load() {
		return errors.New("batch manager is closed")
	}

	if err := m.waitBackpressure(ctx); err != nil {
		return err
	}

	estBytes := EstimateActionBytes(action)
	key := action.Database + "." + action.Table

	m.mu.Lock()
	buf, ok := m.buffers[key]
	if !ok {
		buf = newTableBuffer(action.Database, action.Table)
		m.buffers[key] = buf
	}
	buf.append(action, seq, lsn, isSnapshot, estBytes, time.Now())
	curBytes := m.bufferedBytes.Add(estBytes)
	m.metrics.AddBufferedRows(action.Database, action.Table, 1)
	m.metrics.SetBufferedBytes(curBytes)
	if m.ackTracker != nil {
		m.metrics.SetAckWatermarkLag(m.ackTracker.Pending())
	}

	rowLimit := m.cfg.SizeLimit
	if isSnapshot && m.cfg.SnapshotSizeLimit > 0 {
		rowLimit = m.cfg.SnapshotSizeLimit
	}

	var toFlush *clickhouse.Batch
	if len(buf.actions) >= rowLimit {
		toFlush = buf.drain("size")
	} else if buf.byteSize >= m.byteSizeLimit {
		toFlush = buf.drain("bytes")
	}
	m.mu.Unlock()

	if toFlush == nil {
		return nil
	}

	if isSnapshot {
		return m.executeFlush(ctx, buf, toFlush)
	}

	m.dispatchAsyncFlush(ctx, buf, toFlush)
	return nil
}

// FlushTable synchronously flushes any buffered rows for database.table and waits
// for any in-flight write for that table to finish (used as a TRUNCATE barrier).
func (m *Manager) FlushTable(ctx context.Context, database, table string) error {
	key := database + "." + table

	m.mu.Lock()
	buf, ok := m.buffers[key]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	batch := buf.drain("barrier")
	m.mu.Unlock()

	if batch != nil {
		if err := m.executeFlush(ctx, buf, batch); err != nil {
			return err
		}
	}

	// Ensure any previously dispatched async flushes for this table have completed.
	buf.wg.Wait()
	return nil
}

// FlushAll synchronously drains all non-empty table buffers and waits for every
// in-flight async flush to complete.
func (m *Manager) FlushAll(ctx context.Context) error {
	type pendingFlush struct {
		buf   *tableBuffer
		batch *clickhouse.Batch
	}

	m.mu.Lock()
	var pending []pendingFlush
	for _, buf := range m.buffers {
		if b := buf.drain("flush_all"); b != nil {
			pending = append(pending, pendingFlush{buf: buf, batch: b})
		}
	}
	m.mu.Unlock()

	var errs []error
	for _, item := range pending {
		if err := m.executeFlush(ctx, item.buf, item.batch); err != nil {
			errs = append(errs, err)
		}
	}

	m.wg.Wait()
	return errors.Join(errs...)
}

// Close stops the background ticker and flushes all remaining buffered rows.
func (m *Manager) Close(ctx context.Context) error {
	var flushErr error
	m.closeOnce.Do(func() {
		m.closed.Store(true)
		close(m.tickerStop)
		m.startOnce.Do(func() {
			close(m.tickerDone)
		})
		<-m.tickerDone
		flushErr = m.FlushAll(ctx)
	})
	return flushErr
}

// BufferedBytes returns the total estimated bytes currently buffered or in flight.
func (m *Manager) BufferedBytes() int64 {
	return m.bufferedBytes.Load()
}

func (m *Manager) waitBackpressure(ctx context.Context) error {
	for m.bufferedBytes.Load() >= m.maxBufferedBytes {
		// Prevent deadlock if many small tables hold buffered bytes without hitting per-table limits.
		m.flushLargestBufferAsync(ctx)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.freedCh:
		case <-time.After(25 * time.Millisecond):
		}
	}
	return nil
}

func (m *Manager) flushLargestBufferAsync(ctx context.Context) {
	m.mu.Lock()
	var largestBuf *tableBuffer
	for _, buf := range m.buffers {
		if len(buf.actions) > 0 && (largestBuf == nil || buf.byteSize > largestBuf.byteSize) {
			largestBuf = buf
		}
	}
	var batch *clickhouse.Batch
	if largestBuf != nil {
		batch = largestBuf.drain("backpressure")
	}
	m.mu.Unlock()

	if batch != nil {
		m.dispatchAsyncFlush(ctx, largestBuf, batch)
	}
}

func (m *Manager) flushExpired(ctx context.Context, maxAge time.Duration) {
	if m.closed.Load() {
		return
	}
	now := time.Now()
	type expiredItem struct {
		buf   *tableBuffer
		batch *clickhouse.Batch
	}

	m.mu.Lock()
	var expired []expiredItem
	for _, buf := range m.buffers {
		if len(buf.actions) > 0 && now.Sub(buf.createdAt) >= maxAge {
			if b := buf.drain("ticker"); b != nil {
				expired = append(expired, expiredItem{buf: buf, batch: b})
			}
		}
	}
	m.mu.Unlock()

	for _, item := range expired {
		m.dispatchAsyncFlush(ctx, item.buf, item.batch)
	}
}

func (m *Manager) dispatchAsyncFlush(ctx context.Context, buf *tableBuffer, batch *clickhouse.Batch) {
	m.wg.Add(1)
	buf.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer buf.wg.Done()
		if err := m.executeFlush(ctx, buf, batch); err != nil && m.logger != nil {
			m.logger.Error("async batch flush failed",
				"database", batch.Database,
				"table", batch.Table,
				"rows", len(batch.Actions),
				"error", err,
			)
		}
	}()
}

func (m *Manager) executeFlush(ctx context.Context, buf *tableBuffer, batch *clickhouse.Batch) error {
	defer func() {
		newBytes := m.bufferedBytes.Add(-batch.ByteSize)
		m.metrics.AddBufferedRows(batch.Database, batch.Table, -len(batch.Actions))
		m.metrics.SetBufferedBytes(newBytes)
		select {
		case m.freedCh <- struct{}{}:
		default:
		}
	}()

	// Acquire global concurrency slot, then per-table ordering lock.
	select {
	case m.inFlightSem <- struct{}{}:
		m.metrics.IncInFlightBatches()
		defer func() {
			m.metrics.DecInFlightBatches()
			<-m.inFlightSem
		}()
	case <-ctx.Done():
		return ctx.Err()
	}

	buf.flushMu.Lock()
	defer buf.flushMu.Unlock()

	res, spilled, err := m.write(ctx, batch)
	if spilled {
		// Every chunk is in the queue: the WAL positions may be acknowledged.
		if m.ackTracker != nil && len(batch.Seqs) > 0 {
			_ = m.ackTracker.MarkDone(batch.Seqs...)
			m.metrics.SetAckWatermarkLag(m.ackTracker.Pending())
		}
		return nil
	}
	if err != nil {
		m.metrics.IncBatchFlushed(batch.Database, batch.Table, batch.Reason, "error")
		if m.responseHandler != nil {
			m.responseHandler.OnError(ctx, res, err)
		}
		if m.errorHandler != nil {
			handledErr := m.errorHandler(ctx, err, batch)
			if handledErr == nil {
				// User errorHandler handled/swallowed the failure; retire sequences.
				if m.ackTracker != nil && len(batch.Seqs) > 0 {
					_ = m.ackTracker.MarkDone(batch.Seqs...)
					m.metrics.SetAckWatermarkLag(m.ackTracker.Pending())
				}
				return nil
			}
			err = handledErr
		}
		if !errors.Is(err, context.Canceled) {
			m.metrics.IncPermanentError(batch.Database, batch.Table, "write_error")
			if m.onPermErr == config.PermanentErrorDLQ && m.dlqWriter != nil {
				if dlqErr := m.dlqWriter.WriteFailedBatch(ctx, batch, err, "write_error"); dlqErr == nil {
					if m.ackTracker != nil && len(batch.Seqs) > 0 {
						_ = m.ackTracker.MarkDone(batch.Seqs...)
						m.metrics.SetAckWatermarkLag(m.ackTracker.Pending())
					}
					return nil
				} else {
					err = errors.Join(err, dlqErr)
				}
			}
			if m.onFatal != nil {
				m.onFatal(err)
			}
		}
		return err
	}

	m.recordBatchSuccessMetrics(batch, res)

	if m.ackTracker != nil && len(batch.Seqs) > 0 {
		if ackErr := m.ackTracker.MarkDone(batch.Seqs...); ackErr != nil && m.logger != nil {
			m.logger.Error("failed to mark batch sequences acked", "error", ackErr)
		}
		m.metrics.SetAckWatermarkLag(m.ackTracker.Pending())
	}
	if m.responseHandler != nil {
		m.responseHandler.OnSuccess(ctx, res)
	}
	return nil
}

func (m *Manager) recordBatchSuccessMetrics(batch *clickhouse.Batch, res *clickhouse.BatchResult) {
	if m.metrics == nil || batch == nil {
		return
	}
	m.metrics.IncBatchFlushed(batch.Database, batch.Table, batch.Reason, "ok")
	if res != nil {
		m.metrics.ObserveFlushDuration(batch.Database, batch.Table, res.Duration)
	}
	m.metrics.ObserveBatchRows(batch.Database, batch.Table, len(batch.Actions))
	m.metrics.AddBytesWritten(batch.Database, batch.Table, batch.ByteSize)

	opCounts := make(map[string]int, 4)
	now := time.Now().UTC()
	for _, a := range batch.Actions {
		op := a.Operation
		if op == "" {
			if a.IsDelete {
				op = "d"
			} else {
				op = "c"
			}
		}
		opCounts[op]++
		if !a.EventTime.IsZero() {
			m.metrics.ObserveEndToEndLag(batch.Database, batch.Table, now.Sub(a.EventTime))
		}
	}
	for op, cnt := range opCounts {
		m.metrics.AddRowsWritten(batch.Database, batch.Table, op, cnt)
	}
}
