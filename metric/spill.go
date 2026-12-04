package metric

import "github.com/prometheus/client_golang/prometheus"

func newSpillMetrics(m *Metrics) {
	m.SpillCircuitOpen = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "spill_circuit_open",
		Help:      "1 while the spill circuit is open and batches go to the SQS queue instead of ClickHouse.",
	})
	m.SpilledRowsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "spilled_rows_total",
		Help:      "Rows sent to the spill queue.",
	}, []string{"database", "table"})
	m.DrainedRowsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "drained_rows_total",
		Help:      "Rows replayed from the spill queue into ClickHouse.",
	}, []string{"database", "table"})
	m.SpillErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "spill_errors_total",
		Help:      "Spill and drain failures by reason.",
	}, []string{"reason"})
	m.SpillQueueApproxMessages = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "spill_queue_approx_messages",
		Help:      "Approximate number of messages in the spill queue (visible, in flight and delayed).",
	})
}

func (m *Metrics) SetSpillCircuitOpen(open bool) {
	if m == nil {
		return
	}
	v := 0.0
	if open {
		v = 1
	}
	m.SpillCircuitOpen.Set(v)
}

func (m *Metrics) AddSpilledRows(database, table string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.SpilledRowsTotal.WithLabelValues(database, table).Add(float64(n))
}

func (m *Metrics) AddDrainedRows(database, table string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.DrainedRowsTotal.WithLabelValues(database, table).Add(float64(n))
}

// IncSpillError counts a failure. reason must be a fixed, low-cardinality string.
func (m *Metrics) IncSpillError(reason string) {
	if m == nil {
		return
	}
	m.SpillErrorsTotal.WithLabelValues(reason).Inc()
}

func (m *Metrics) SetSpillQueueApproxMessages(n int64) {
	if m == nil {
		return
	}
	m.SpillQueueApproxMessages.Set(float64(n))
}
