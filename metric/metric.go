package metric

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const namespace = "go_pq_cdc_clickhouse"

// Metrics holds all Prometheus collectors exposed by the ClickHouse CDC sink.
type Metrics struct {
	RowsWrittenTotal      *prometheus.CounterVec
	BatchesFlushedTotal   *prometheus.CounterVec
	BytesWrittenTotal     *prometheus.CounterVec
	FlushDurationSeconds  *prometheus.HistogramVec
	BatchRows             *prometheus.HistogramVec
	EndToEndLagSeconds    *prometheus.HistogramVec
	BufferedRows          *prometheus.GaugeVec
	BufferedBytes         prometheus.Gauge
	InFlightBatches       prometheus.Gauge
	AckWatermarkLagEvents prometheus.Gauge
	RetriesTotal          *prometheus.CounterVec
	PermanentErrorsTotal  *prometheus.CounterVec
	DLQRowsTotal          *prometheus.CounterVec
	PKUpdatesSplitTotal   *prometheus.CounterVec
	ToastEventsTotal      *prometheus.CounterVec
	SnapshotRowsDropped   *prometheus.CounterVec

	SpillCircuitOpen         prometheus.Gauge
	SpilledRowsTotal         *prometheus.CounterVec
	DrainedRowsTotal         *prometheus.CounterVec
	SpillErrorsTotal         *prometheus.CounterVec
	SpillQueueApproxMessages prometheus.Gauge
}

// New initializes all ClickHouse CDC sink Prometheus collectors.
func New() *Metrics {
	m := &Metrics{
		RowsWrittenTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "rows_written_total",
			Help:      "Total number of rows durably written to ClickHouse.",
		}, []string{"database", "table", "operation"}),

		BatchesFlushedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "batches_flushed_total",
			Help:      "Total number of ClickHouse batch flushes by reason and status.",
		}, []string{"database", "table", "reason", "status"}),

		BytesWrittenTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "bytes_written_total",
			Help:      "Estimated uncompressed payload bytes written to ClickHouse.",
		}, []string{"database", "table"}),

		FlushDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "flush_duration_seconds",
			Help:      "Duration of ClickHouse batch INSERT calls in seconds.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"database", "table"}),

		BatchRows: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "batch_rows",
			Help:      "Distribution of row counts per flushed ClickHouse batch.",
			Buckets:   []float64{1, 10, 100, 500, 1000, 5000, 10000, 25000, 50000, 100000, 250000},
		}, []string{"database", "table"}),

		EndToEndLagSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "end_to_end_lag_seconds",
			Help:      "Time elapsed between PostgreSQL event timestamp and ClickHouse write confirmation.",
			Buckets:   []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300},
		}, []string{"database", "table"}),

		BufferedRows: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "buffered_rows",
			Help:      "Rows currently buffered in memory awaiting ClickHouse flush.",
		}, []string{"database", "table"}),

		BufferedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "buffered_bytes",
			Help:      "Total estimated memory bytes buffered or in-flight across all table batchers.",
		}),

		InFlightBatches: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "inflight_batches",
			Help:      "Number of concurrent ClickHouse write requests currently in flight.",
		}),

		AckWatermarkLagEvents: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "ack_watermark_lag_events",
			Help:      "Number of unacknowledged events waiting behind the oldest unflushed batch.",
		}),

		RetriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "retries_total",
			Help:      "Total transient ClickHouse write retries by error code.",
		}, []string{"database", "table", "error_code"}),

		PermanentErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "permanent_errors_total",
			Help:      "Total non-retryable errors encountered by the ClickHouse sink.",
		}, []string{"database", "table", "reason"}),

		DLQRowsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dlq_rows_total",
			Help:      "Total rows routed to the ClickHouse Dead Letter Queue table.",
		}, []string{"database", "table"}),

		PKUpdatesSplitTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "pk_updates_split_total",
			Help:      "Total PostgreSQL primary-key updates split into tombstone + upsert.",
		}, []string{"database", "table"}),

		ToastEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "toast_events_total",
			Help:      "Total unchanged PostgreSQL TOAST column encounters by action.",
		}, []string{"database", "table", "action"}),

		SnapshotRowsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "snapshot_rows_dropped_total",
			Help:      "Snapshot rows discarded after a fatal sink error. Non-zero means the snapshot must be re-run.",
		}, []string{"schema", "table"}),
	}
	newSpillMetrics(m)
	return m
}

// Collectors returns all Prometheus collectors for registration via SetMetricCollectors.
func (m *Metrics) Collectors() []prometheus.Collector {
	if m == nil {
		return nil
	}
	return []prometheus.Collector{
		m.RowsWrittenTotal,
		m.BatchesFlushedTotal,
		m.BytesWrittenTotal,
		m.FlushDurationSeconds,
		m.BatchRows,
		m.EndToEndLagSeconds,
		m.BufferedRows,
		m.BufferedBytes,
		m.InFlightBatches,
		m.AckWatermarkLagEvents,
		m.RetriesTotal,
		m.PermanentErrorsTotal,
		m.DLQRowsTotal,
		m.PKUpdatesSplitTotal,
		m.ToastEventsTotal,
		m.SnapshotRowsDropped,
		m.SpillCircuitOpen,
		m.SpilledRowsTotal,
		m.DrainedRowsTotal,
		m.SpillErrorsTotal,
		m.SpillQueueApproxMessages,
	}
}

// IncSnapshotRowDropped counts a snapshot row discarded after a fatal error.
func (m *Metrics) IncSnapshotRowDropped(schema, table string) {
	if m == nil {
		return
	}
	m.SnapshotRowsDropped.WithLabelValues(schema, table).Inc()
}

func (m *Metrics) AddRowsWritten(database, table, operation string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.RowsWrittenTotal.WithLabelValues(database, table, operation).Add(float64(n))
}

func (m *Metrics) IncBatchFlushed(database, table, reason, status string) {
	if m == nil {
		return
	}
	m.BatchesFlushedTotal.WithLabelValues(database, table, reason, status).Inc()
}

func (m *Metrics) AddBytesWritten(database, table string, bytes int64) {
	if m == nil || bytes <= 0 {
		return
	}
	m.BytesWrittenTotal.WithLabelValues(database, table).Add(float64(bytes))
}

func (m *Metrics) ObserveFlushDuration(database, table string, d time.Duration) {
	if m == nil {
		return
	}
	m.FlushDurationSeconds.WithLabelValues(database, table).Observe(d.Seconds())
}

func (m *Metrics) ObserveBatchRows(database, table string, rows int) {
	if m == nil {
		return
	}
	m.BatchRows.WithLabelValues(database, table).Observe(float64(rows))
}

func (m *Metrics) ObserveEndToEndLag(database, table string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.EndToEndLagSeconds.WithLabelValues(database, table).Observe(d.Seconds())
}

func (m *Metrics) AddBufferedRows(database, table string, delta int) {
	if m == nil || delta == 0 {
		return
	}
	m.BufferedRows.WithLabelValues(database, table).Add(float64(delta))
}

func (m *Metrics) SetBufferedBytes(bytes int64) {
	if m == nil {
		return
	}
	m.BufferedBytes.Set(float64(bytes))
}

func (m *Metrics) IncInFlightBatches() {
	if m == nil {
		return
	}
	m.InFlightBatches.Inc()
}

func (m *Metrics) DecInFlightBatches() {
	if m == nil {
		return
	}
	m.InFlightBatches.Dec()
}

func (m *Metrics) SetAckWatermarkLag(lag uint64) {
	if m == nil {
		return
	}
	m.AckWatermarkLagEvents.Set(float64(lag))
}

func (m *Metrics) IncRetry(database, table, errorCode string) {
	if m == nil {
		return
	}
	m.RetriesTotal.WithLabelValues(database, table, errorCode).Inc()
}

func (m *Metrics) IncPermanentError(database, table, reason string) {
	if m == nil {
		return
	}
	m.PermanentErrorsTotal.WithLabelValues(database, table, reason).Inc()
}

func (m *Metrics) AddDLQRows(database, table string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.DLQRowsTotal.WithLabelValues(database, table).Add(float64(n))
}

func (m *Metrics) IncPKUpdateSplit(database, table string) {
	if m == nil {
		return
	}
	m.PKUpdatesSplitTotal.WithLabelValues(database, table).Inc()
}

func (m *Metrics) IncToastEvent(database, table, action string) {
	if m == nil {
		return
	}
	m.ToastEventsTotal.WithLabelValues(database, table, action).Inc()
}
