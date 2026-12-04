package metric

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpillMetrics(t *testing.T) {
	m := New()

	m.SetSpillCircuitOpen(true)
	assert.InDelta(t, 1, testutil.ToFloat64(m.SpillCircuitOpen), 0)
	m.SetSpillCircuitOpen(false)
	assert.InDelta(t, 0, testutil.ToFloat64(m.SpillCircuitOpen), 0)

	m.AddSpilledRows("analytics", "users", 3)
	m.AddSpilledRows("analytics", "users", 0)
	assert.InDelta(t, 3, testutil.ToFloat64(m.SpilledRowsTotal.WithLabelValues("analytics", "users")), 0)

	m.AddDrainedRows("analytics", "users", 2)
	assert.InDelta(t, 2, testutil.ToFloat64(m.DrainedRowsTotal.WithLabelValues("analytics", "users")), 0)

	m.IncSpillError("send")
	m.IncSpillError("send")
	assert.InDelta(t, 2, testutil.ToFloat64(m.SpillErrorsTotal.WithLabelValues("send")), 0)

	m.SetSpillQueueApproxMessages(42)
	assert.InDelta(t, 42, testutil.ToFloat64(m.SpillQueueApproxMessages), 0)

	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(collectorsOf(m.Collectors())))
	families, err := reg.Gather()
	require.NoError(t, err)
	registered := map[string]bool{}
	for _, f := range families {
		registered[f.GetName()] = true
	}
	for _, want := range []string{
		"go_pq_cdc_clickhouse_spill_circuit_open",
		"go_pq_cdc_clickhouse_spilled_rows_total",
		"go_pq_cdc_clickhouse_drained_rows_total",
		"go_pq_cdc_clickhouse_spill_errors_total",
		"go_pq_cdc_clickhouse_spill_queue_approx_messages",
	} {
		assert.True(t, registered[want], "%s is not among Collectors()", want)
	}
}

// collectorsOf merges collectors into one, so a registry can gather them.
type collectorsOf []prometheus.Collector

func (c collectorsOf) Describe(ch chan<- *prometheus.Desc) {
	for _, x := range c {
		x.Describe(ch)
	}
}

func (c collectorsOf) Collect(ch chan<- prometheus.Metric) {
	for _, x := range c {
		x.Collect(ch)
	}
}

func TestSpillMetrics_NilSafe(t *testing.T) {
	var m *Metrics
	assert.NotPanics(t, func() {
		m.SetSpillCircuitOpen(true)
		m.AddSpilledRows("a", "b", 1)
		m.AddDrainedRows("a", "b", 1)
		m.IncSpillError("send")
		m.SetSpillQueueApproxMessages(1)
	})
}
