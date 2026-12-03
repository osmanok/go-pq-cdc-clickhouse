//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrometheusMetricsEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("metrics_users")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			name String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'Alice')`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET id = 2 WHERE id = 1`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id = 2`, table))
	require.NoError(t, err)

	metricsURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", cfg.CDC.Metric.Port)
	expectedDeleteMetric := `go_pq_cdc_clickhouse_rows_written_total{database="analytics",operation="d",table="` + table + `"} 1`

	var body string
	require.Eventually(t, func() bool {
		resp, gErr := http.Get(metricsURL) //nolint:gosec // test local ephemeral port
		if gErr != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		b, rErr := io.ReadAll(resp.Body)
		if rErr != nil {
			return false
		}
		body = string(b)
		return strings.Contains(body, expectedDeleteMetric)
	}, 15*time.Second, 200*time.Millisecond)

	assert.Contains(t, body, `go_pq_cdc_clickhouse_rows_written_total{database="analytics",operation="c",table="`+table+`"} 1`)
	assert.Contains(t, body, `go_pq_cdc_clickhouse_rows_written_total{database="analytics",operation="u",table="`+table+`"} 2`)
	assert.Contains(t, body, expectedDeleteMetric)
	assert.Contains(t, body, `go_pq_cdc_clickhouse_pk_updates_split_total{database="analytics",table="`+table+`"} 1`)
	assert.Contains(t, body, `go_pq_cdc_clickhouse_batches_flushed_total{database="analytics"`)
	assert.Contains(t, body, `go_pq_cdc_clickhouse_flush_duration_seconds_count{database="analytics",table="`+table+`"}`)
}
