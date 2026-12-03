package writer

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
)

// DLQRecord represents a failed CDC row routed to the ClickHouse Dead Letter Queue.
type DLQRecord struct {
	SourceDatabase string
	SourceTable    string
	TargetDatabase string
	TargetTable    string
	Operation      string
	LSN            uint64
	ErrorReason    string
	ErrorMessage   string
	Payload        string
	FailedAt       time.Time
}

// DLQWriter persists permanently failed CDC events into a ClickHouse DLQ table.
type DLQWriter struct {
	client   clickhouse.Client
	cfg      config.ClickHouseConfig
	database string
	table    string
	metrics  *metric.Metrics
	logger   logger.Logger
}

// NewDLQWriter constructs a DLQWriter targeting cfg.DLQ.Database / cfg.DLQ.Table.
func NewDLQWriter(client clickhouse.Client, cfg config.ClickHouseConfig, m *metric.Metrics, log logger.Logger) *DLQWriter {
	db := cfg.DLQ.Database
	if db == "" {
		db = cfg.Database
	}
	return &DLQWriter{
		client:   client,
		cfg:      cfg,
		database: db,
		table:    cfg.DLQ.Table,
		metrics:  m,
		logger:   log,
	}
}

// DLQTableDDL returns the CREATE TABLE IF NOT EXISTS statement for the ClickHouse DLQ table.
// A positive retentionDays expires rows that many days after failed_at; any
// other value creates the table without a TTL.
func DLQTableDDL(database, table, cluster string, retentionDays int) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE IF NOT EXISTS ")
	b.WriteString(quoteIdent(database))
	b.WriteByte('.')
	b.WriteString(quoteIdent(table))
	if strings.TrimSpace(cluster) != "" {
		b.WriteString(" ON CLUSTER ")
		b.WriteString(quoteIdent(cluster))
	}
	b.WriteString(` (
	source_database LowCardinality(String),
	source_table    String,
	target_database LowCardinality(String),
	target_table    String,
	operation       LowCardinality(String),
	lsn             UInt64,
	error_reason    LowCardinality(String),
	error_message   String,
	payload         String,
	failed_at       DateTime64(6, 'UTC')
)
ENGINE = MergeTree()
ORDER BY (failed_at, target_database, target_table)`)
	if retentionDays > 0 {
		fmt.Fprintf(&b, "\nTTL toDateTime(failed_at) + INTERVAL %d DAY", retentionDays)
	}
	return b.String()
}

// EnsureTable creates the ClickHouse DLQ table if it does not already exist.
// An existing table keeps its current TTL.
func (w *DLQWriter) EnsureTable(ctx context.Context) error {
	ddl := DLQTableDDL(w.database, w.table, w.cfg.Cluster, w.cfg.DLQ.RetentionDays)
	if err := w.client.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("create clickhouse dlq table %s.%s: %w", w.database, w.table, err)
	}
	return nil
}

// WriteFailedBatch serializes every action in batch and inserts it into the DLQ table.
func (w *DLQWriter) WriteFailedBatch(ctx context.Context, batch *clickhouse.Batch, writeErr error, reason string) error {
	if batch == nil || len(batch.Actions) == 0 {
		return nil
	}

	now := time.Now().UTC()
	errMsg := ""
	if writeErr != nil {
		errMsg = writeErr.Error()
	}

	records := make([]DLQRecord, 0, len(batch.Actions))
	for _, action := range batch.Actions {
		targetDB := action.Database
		if targetDB == "" {
			targetDB = batch.Database
		}
		targetTable := action.Table
		if targetTable == "" {
			targetTable = batch.Table
		}
		op := action.Operation
		if op == "" {
			if action.IsDelete {
				op = "d"
			} else {
				op = "c"
			}
		}
		lsn := action.Version
		if lsn == 0 {
			lsn = uint64(batch.LastLSN)
		}
		records = append(records, DLQRecord{
			SourceDatabase: targetDB,
			SourceTable:    targetTable,
			TargetDatabase: targetDB,
			TargetTable:    targetTable,
			Operation:      op,
			LSN:            lsn,
			ErrorReason:    reason,
			ErrorMessage:   errMsg,
			Payload:        SerializePayload(action.Values),
			FailedAt:       now,
		})
	}

	return w.WriteRecords(ctx, records)
}

// WriteRecords inserts one or more DLQRecords into the configured ClickHouse DLQ table.
func (w *DLQWriter) WriteRecords(ctx context.Context, records []DLQRecord) error {
	if len(records) == 0 {
		return nil
	}

	query := fmt.Sprintf(
		"INSERT INTO %s.%s (`source_database`, `source_table`, `target_database`, `target_table`, `operation`, `lsn`, `error_reason`, `error_message`, `payload`, `failed_at`)",
		quoteIdent(w.database), quoteIdent(w.table),
	)

	nw := &NativeWriter{cfg: w.cfg, logger: w.logger}
	err := nw.withRetry(ctx, w.database, w.table, func(_ int) (bool, error) {
		chBatch, err := w.client.PrepareBatch(ctx, query)
		if err != nil {
			return IsRetryable(ctx, err), fmt.Errorf("prepare dlq batch: %w", err)
		}

		for i, rec := range records {
			failedAt := rec.FailedAt
			if failedAt.IsZero() {
				failedAt = time.Now().UTC()
			}
			if err := chBatch.Append(
				rec.SourceDatabase,
				rec.SourceTable,
				rec.TargetDatabase,
				rec.TargetTable,
				rec.Operation,
				rec.LSN,
				rec.ErrorReason,
				rec.ErrorMessage,
				rec.Payload,
				failedAt.UTC(),
			); err != nil {
				_ = chBatch.Abort()
				return false, fmt.Errorf("append dlq record[%d]: %w", i, err)
			}
		}

		if err := chBatch.Send(); err != nil {
			return IsRetryable(ctx, err), fmt.Errorf("send dlq batch: %w", err)
		}
		return false, nil
	})
	if err != nil {
		return err
	}

	type targetKey struct{ db, table string }
	counts := make(map[targetKey]int)
	for _, rec := range records {
		counts[targetKey{rec.TargetDatabase, rec.TargetTable}]++
	}
	for k, n := range counts {
		w.metrics.AddDLQRows(k.db, k.table, n)
	}
	return nil
}

// SerializePayload marshals row values into a compact JSON string for DLQ storage.
func SerializePayload(values any) string {
	if values == nil {
		return "{}"
	}
	b, err := json.Marshal(values)
	if err != nil {
		return fmt.Sprintf("%q", fmt.Sprintf("%+v", values))
	}
	return string(b)
}
