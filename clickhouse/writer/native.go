package writer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/google/uuid"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
)

// NativeWriter writes batches to ClickHouse via clickhouse-go/v2 PrepareBatch.
// It serves both protocols: over native it fills whole columns, over HTTP
// (database/sql, whose batches expose no columns) it appends row by row.
type NativeWriter struct {
	client          clickhouse.Client
	schemaInspector *clickhouse.SchemaInspector
	cfg             config.ClickHouseConfig
	slotName        string
	metrics         *metric.Metrics
	logger          logger.Logger
	// onToken, when set by tests, observes the dedup token of every write attempt.
	onToken        func(string)
	gate           RetryGate
	attemptTimeout time.Duration
}

// ErrCircuitOpen is returned, wrapping the last write error, when a retry
// loop is cut short because the spill circuit opened.
var ErrCircuitOpen = errors.New("spill circuit is open")

// RetryGate watches write retries and can cut them short: the spill
// circuit breaker. Failure is called for every retryable error, Success for
// every successful attempt. Once Opened is closed, retrying stops.
type RetryGate interface {
	Failure()
	Success()
	IsOpen() bool
	Opened() <-chan struct{}
}

// SetRetryGate attaches the spill circuit breaker. Call it before writing.
// attemptTimeout, if positive, bounds each write attempt: a frozen server
// makes a write hang rather than fail (clickhouse-go times out reads only
// when the context has a deadline), and the breaker only sees failures.
func (w *NativeWriter) SetRetryGate(g RetryGate, attemptTimeout time.Duration) {
	w.gate = g
	w.attemptTimeout = attemptTimeout
}

// attempt returns the context for one write attempt.
func (w *NativeWriter) attempt(ctx context.Context) (context.Context, context.CancelFunc) {
	if w.attemptTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, w.attemptTimeout)
}

// NewNativeWriter creates a NativeWriter. Pass the inspector that schema
// evolution uses so both share one column cache; nil creates a private one.
func NewNativeWriter(client clickhouse.Client, inspector *clickhouse.SchemaInspector, cfg config.ClickHouseConfig, slotName string, log logger.Logger) *NativeWriter {
	if inspector == nil {
		inspector = clickhouse.NewSchemaInspector(client)
	}
	return &NativeWriter{
		client:          client,
		schemaInspector: inspector,
		cfg:             cfg,
		slotName:        slotName,
		logger:          log,
	}
}

// SetMetrics attaches Prometheus collectors to the writer.
func (w *NativeWriter) SetMetrics(m *metric.Metrics) {
	w.metrics = m
}

// WriteBatch inserts all rows in batch into ClickHouse with retries and optional deduplication tokens.
func (w *NativeWriter) WriteBatch(ctx context.Context, batch *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	if batch == nil || len(batch.Actions) == 0 {
		return &clickhouse.BatchResult{}, nil
	}

	start := time.Now()
	token := ""
	if w.cfg.DedupTokenEnabled() {
		token = batch.DedupToken
		if token == "" {
			token = dedupToken(w.slotName, batch, uuid.NewString)
		}
	}

	result := &clickhouse.BatchResult{
		Database:   batch.Database,
		Table:      batch.Table,
		RowCount:   len(batch.Actions),
		ByteSize:   batch.ByteSize,
		FirstLSN:   batch.FirstLSN,
		LastLSN:    batch.LastLSN,
		DedupToken: token,
	}

	schemaRefreshed := false
	err := w.withRetry(ctx, batch.Database, batch.Table, func(attempt int) (bool, error) {
		result.Attempts = attempt
		actx, cancel := w.attempt(ctx)
		err := w.writeOnce(actx, batch, token)
		cancel()
		if err == nil {
			return false, nil
		}
		if IsSchemaError(err) && !schemaRefreshed {
			schemaRefreshed = true
			w.schemaInspector.Invalidate(batch.Database, batch.Table)
			return true, err
		}
		return IsRetryable(ctx, err), err
	})

	result.Duration = time.Since(start)
	if err != nil {
		return result, err
	}
	return result, nil
}

// dedupToken returns the insert_deduplication_token for batch, computed once per
// batch so that every retry of it reuses the same token.
//
// A WAL batch is identified by its LSN range and row count. Snapshot rows all
// carry the snapshot LSN, so a snapshot batch gets a random id instead: equal
// LSN ranges would otherwise make a deduplicating engine drop every full
// snapshot batch after the first one. An empty string disables the token.
func dedupToken(slotName string, batch *clickhouse.Batch, newID func() string) string {
	if batch.Snapshot {
		return fmt.Sprintf("%s:%s.%s:snapshot:%d:%s", slotName, batch.Database, batch.Table, batch.FirstLSN, newID())
	}
	if batch.FirstLSN == 0 {
		return ""
	}
	return fmt.Sprintf("%s:%s.%s:%d-%d:%d",
		slotName, batch.Database, batch.Table, batch.FirstLSN, batch.LastLSN, len(batch.Actions),
	)
}

func (w *NativeWriter) writeOnce(ctx context.Context, batch *clickhouse.Batch, dedupToken string) error {
	schema, err := w.schemaInspector.Get(ctx, batch.Database, batch.Table)
	if err != nil {
		return err
	}

	cols := w.selectTargetColumns(schema, batch.Actions)
	if len(cols) == 0 {
		return fmt.Errorf("no matching ClickHouse columns found for %s.%s", batch.Database, batch.Table)
	}

	query := buildInsertQuery(batch.Database, batch.Table, cols)

	if w.onToken != nil {
		w.onToken(dedupToken)
	}
	writeCtx := ctx
	if dedupToken != "" {
		writeCtx = ch.Context(ctx, ch.WithSettings(ch.Settings{
			"insert_deduplication_token": dedupToken,
		}))
	}

	chBatch, err := w.client.PrepareBatch(writeCtx, query)
	if err != nil {
		return fmt.Errorf("prepare batch for %s.%s: %w", batch.Database, batch.Table, err)
	}

	if len(cols) > 0 && chBatch.Column(0) != nil {
		for colIdx, col := range cols {
			if err := clickhouse.AppendColumn(chBatch.Column(colIdx), col, batch.Actions, w.cfg); err != nil {
				_ = chBatch.Abort()
				return fmt.Errorf("encode column %s.%s.%s: %w", batch.Database, batch.Table, col.Name, err)
			}
		}
	} else {
		rowVals := make([]any, len(cols))
		for rowIdx, action := range batch.Actions {
			for colIdx, col := range cols {
				rawVal := clickhouse.ExtractColumnRawValue(action, col.Name, w.cfg.MetadataColumns)
				converted, cErr := clickhouse.ConvertValue(rawVal, col.Type, action.IsDelete, w.cfg.NullPolicy)
				if cErr != nil {
					_ = chBatch.Abort()
					return fmt.Errorf("convert column %s.%s.%s at row %d: %w", batch.Database, batch.Table, col.Name, rowIdx, cErr)
				}
				rowVals[colIdx] = converted
			}

			if err := chBatch.Append(rowVals...); err != nil {
				_ = chBatch.Abort()
				return fmt.Errorf("append row %d to %s.%s: %w", rowIdx, batch.Database, batch.Table, err)
			}
		}
	}

	if err := chBatch.Send(); err != nil {
		return fmt.Errorf("send batch to %s.%s: %w", batch.Database, batch.Table, err)
	}
	return nil
}

// TruncateTable executes TRUNCATE TABLE IF EXISTS ... SYNC (with optional ON CLUSTER).
func (w *NativeWriter) TruncateTable(ctx context.Context, database, table string) error {
	query := buildTruncateQuery(database, table, w.cfg.Cluster)
	return w.withRetry(ctx, database, table, func(_ int) (bool, error) {
		actx, cancel := w.attempt(ctx)
		err := w.client.Exec(actx, query)
		cancel()
		if err == nil {
			return false, nil
		}
		return IsRetryable(ctx, err), fmt.Errorf("truncate %s.%s: %w", database, table, err)
	})
}

// Close satisfies Writer. The underlying ClickHouse client lifecycle is managed by the Connector.
func (w *NativeWriter) Close() error {
	return nil
}

func (w *NativeWriter) withRetry(ctx context.Context, database, table string, fn func(attempt int) (retryable bool, err error)) error {
	backoff := w.cfg.Retry.InitialInterval
	if backoff <= 0 {
		backoff = 500 * time.Millisecond
	}
	maxBackoff := w.cfg.Retry.MaxInterval
	if maxBackoff <= 0 {
		maxBackoff = 30 * time.Second
	}
	multiplier := w.cfg.Retry.Multiplier
	if multiplier < 1.0 {
		multiplier = 2.0
	}

	var opened <-chan struct{} // nil without a gate: never ready
	for attempt := 1; ; attempt++ {
		retryable, err := fn(attempt)
		if err == nil {
			if w.gate != nil {
				w.gate.Success()
			}
			return nil
		}
		if !retryable {
			return err
		}
		if w.gate != nil {
			w.gate.Failure()
			if w.gate.IsOpen() {
				return fmt.Errorf("%w: %w", ErrCircuitOpen, err)
			}
			opened = w.gate.Opened()
		}
		if w.cfg.Retry.MaxAttempts > 0 && attempt >= w.cfg.Retry.MaxAttempts {
			return err
		}

		w.metrics.IncRetry(database, table, ErrorCodeString(err))

		// Add +/- 20% jitter
		jitterFactor := 0.8 + rand.Float64()*0.4
		wait := time.Duration(float64(backoff) * jitterFactor)
		if wait > maxBackoff {
			wait = maxBackoff
		}

		if w.logger != nil {
			w.logger.Warn("clickhouse write failed, retrying",
				"database", database,
				"table", table,
				"attempt", attempt,
				"retryIn", wait.String(),
				"error", err,
			)
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-opened:
			timer.Stop()
			return fmt.Errorf("%w: %w", ErrCircuitOpen, err)
		case <-timer.C:
		}

		next := time.Duration(float64(backoff) * multiplier)
		if next > maxBackoff {
			next = maxBackoff
		}
		backoff = next
	}
}

func (w *NativeWriter) selectTargetColumns(schema *clickhouse.TableSchema, actions []clickhouse.Action) []clickhouse.ColumnInfo {
	present := make(map[string]struct{}, len(schema.Columns))

	for _, a := range actions {
		for k := range a.Values {
			present[k] = struct{}{}
		}
	}

	if w.cfg.MetadataColumns.Version != "" {
		if _, exists := schema.ColumnMap[w.cfg.MetadataColumns.Version]; exists {
			present[w.cfg.MetadataColumns.Version] = struct{}{}
		}
	}
	if w.cfg.MetadataColumns.IsDeleted != "" {
		if _, exists := schema.ColumnMap[w.cfg.MetadataColumns.IsDeleted]; exists {
			present[w.cfg.MetadataColumns.IsDeleted] = struct{}{}
		}
	}

	cols := make([]clickhouse.ColumnInfo, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		if _, ok := present[col.Name]; ok {
			cols = append(cols, col)
		}
	}
	return cols
}

func buildInsertQuery(database, table string, cols []clickhouse.ColumnInfo) string {
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteIdent(database))
	b.WriteByte('.')
	b.WriteString(quoteIdent(table))
	b.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(c.Name))
	}
	b.WriteByte(')')
	return b.String()
}

func buildTruncateQuery(database, table, cluster string) string {
	var b strings.Builder
	b.WriteString("TRUNCATE TABLE IF EXISTS ")
	b.WriteString(quoteIdent(database))
	b.WriteByte('.')
	b.WriteString(quoteIdent(table))
	if strings.TrimSpace(cluster) != "" {
		b.WriteString(" ON CLUSTER ")
		b.WriteString(quoteIdent(cluster))
	}
	b.WriteString(" SYNC")
	return b.String()
}

func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}
