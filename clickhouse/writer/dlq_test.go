package writer

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDLQTableDDL(t *testing.T) {
	ddl := DLQTableDDL("analytics", "cdc_dlq", "", 30)
	assert.Contains(t, ddl, "CREATE TABLE IF NOT EXISTS `analytics`.`cdc_dlq`")
	assert.Contains(t, ddl, "ENGINE = MergeTree()")

	clusterDDL := DLQTableDDL("analytics", "cdc_dlq", "prod_ch", 30)
	assert.Contains(t, clusterDDL, "ON CLUSTER `prod_ch`")
}

// DLQ rows hold raw row payloads (possibly personal data), so they expire.
func TestDLQTableDDL_Retention(t *testing.T) {
	ddl := DLQTableDDL("analytics", "cdc_dlq", "", 30)
	assert.True(t, strings.HasSuffix(ddl, "TTL toDateTime(failed_at) + INTERVAL 30 DAY"), ddl)

	assert.Contains(t, DLQTableDDL("analytics", "cdc_dlq", "", 7), "INTERVAL 7 DAY")
	assert.NotContains(t, DLQTableDDL("analytics", "cdc_dlq", "", -1), "TTL")
	assert.NotContains(t, DLQTableDDL("analytics", "cdc_dlq", "", 0), "TTL")
}

func TestDLQWriter_EnsureTableUsesConfiguredRetention(t *testing.T) {
	cfg := testWriterConfig()
	cfg.DLQ = config.DLQConfig{Enabled: true, Database: "analytics", Table: "cdc_dlq", RetentionDays: 14}
	client := &mockClient{}
	w := NewDLQWriter(client, cfg, nil, nil)

	require.NoError(t, w.EnsureTable(context.Background()))
	require.Len(t, client.execQueries, 1)
	assert.Contains(t, client.execQueries[0], "INTERVAL 14 DAY")
}

func TestDLQWriter_EnsureWriteAndMetrics(t *testing.T) {
	cfg := testWriterConfig()
	cfg.DLQ = config.DLQConfig{
		Enabled:  true,
		Database: "analytics",
		Table:    "cdc_dlq",
	}

	client := &mockClient{
		sendFailures: 1,
		sendErr:      io.EOF,
	}
	m := metric.New()
	dlq := NewDLQWriter(client, cfg, m, nil)

	require.NoError(t, dlq.EnsureTable(context.Background()))
	require.Len(t, client.execQueries, 1)
	assert.Contains(t, client.execQueries[0], "CREATE TABLE IF NOT EXISTS `analytics`.`cdc_dlq`")

	batch := &clickhouse.Batch{
		Database: "analytics",
		Table:    "orders",
		FirstLSN: pq.LSN(100),
		LastLSN:  pq.LSN(101),
		Actions: []clickhouse.Action{
			{
				Type:      clickhouse.ActionInsert,
				Database:  "analytics",
				Table:     "orders",
				Operation: "c",
				Values:    map[string]any{"id": int64(1), "amount": "bad"},
				Version:   100,
			},
			{
				Type:      clickhouse.ActionInsert,
				Database:  "analytics",
				Table:     "orders",
				Operation: "u",
				Values:    map[string]any{"id": int64(2), "amount": "bad2"},
				Version:   101,
			},
		},
	}

	err := dlq.WriteFailedBatch(context.Background(), batch, errors.New("type mismatch"), "write_error")
	require.NoError(t, err)
	require.Len(t, client.batches, 2) // 1st failed with io.EOF, 2nd succeeded
	lastBatch := client.batches[1]
	require.Len(t, lastBatch.rows, 2)
	assert.Equal(t, "analytics", lastBatch.rows[0][2])
	assert.Equal(t, "orders", lastBatch.rows[0][3])
	assert.Equal(t, "c", lastBatch.rows[0][4])
	assert.Equal(t, uint64(100), lastBatch.rows[0][5])
	assert.Equal(t, "write_error", lastBatch.rows[0][6])
	assert.Equal(t, "type mismatch", lastBatch.rows[0][7])
	assert.JSONEq(t, `{"id":1,"amount":"bad"}`, lastBatch.rows[0][8].(string))
	assert.IsType(t, time.Time{}, lastBatch.rows[0][9])

	assert.Equal(t, float64(2), testutil.ToFloat64(m.DLQRowsTotal.WithLabelValues("analytics", "orders")))
}
