package metric

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetrics_RegisterAndGather(t *testing.T) {
	m := New()
	reg := prometheus.NewRegistry()
	for _, c := range m.Collectors() {
		require.NoError(t, reg.Register(c))
	}

	m.AddRowsWritten("analytics", "users", "c", 10)
	m.IncBatchFlushed("analytics", "users", "size", "ok")
	m.AddBytesWritten("analytics", "users", 2048)
	m.ObserveFlushDuration("analytics", "users", 25*time.Millisecond)
	m.ObserveBatchRows("analytics", "users", 10)
	m.ObserveEndToEndLag("analytics", "users", 100*time.Millisecond)
	m.AddBufferedRows("analytics", "users", 5)
	m.AddBufferedRows("analytics", "users", -2)
	m.SetBufferedBytes(512)
	m.IncInFlightBatches()
	m.DecInFlightBatches()
	m.SetAckWatermarkLag(3)
	m.IncRetry("analytics", "users", "252")
	m.IncPermanentError("analytics", "users", "type_mismatch")
	m.AddDLQRows("analytics", "users", 1)
	m.IncPKUpdateSplit("analytics", "users")
	m.IncToastEvent("analytics", "users", "error")
	m.IncSnapshotRowDropped("public", "users")

	families, err := reg.Gather()
	require.NoError(t, err)

	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}

	expected := []string{
		"go_pq_cdc_clickhouse_rows_written_total",
		"go_pq_cdc_clickhouse_batches_flushed_total",
		"go_pq_cdc_clickhouse_bytes_written_total",
		"go_pq_cdc_clickhouse_flush_duration_seconds",
		"go_pq_cdc_clickhouse_batch_rows",
		"go_pq_cdc_clickhouse_end_to_end_lag_seconds",
		"go_pq_cdc_clickhouse_buffered_rows",
		"go_pq_cdc_clickhouse_buffered_bytes",
		"go_pq_cdc_clickhouse_inflight_batches",
		"go_pq_cdc_clickhouse_ack_watermark_lag_events",
		"go_pq_cdc_clickhouse_retries_total",
		"go_pq_cdc_clickhouse_permanent_errors_total",
		"go_pq_cdc_clickhouse_dlq_rows_total",
		"go_pq_cdc_clickhouse_pk_updates_split_total",
		"go_pq_cdc_clickhouse_toast_events_total",
		"go_pq_cdc_clickhouse_snapshot_rows_dropped_total",
	}
	for _, name := range expected {
		assert.True(t, names[name], "missing metric family %s", name)
	}

	// Nil receiver safety
	var nilM *Metrics
	assert.Nil(t, nilM.Collectors())
	nilM.AddRowsWritten("a", "b", "c", 1)
	nilM.SetBufferedBytes(10)
}
