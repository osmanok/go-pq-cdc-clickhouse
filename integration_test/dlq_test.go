//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDLQRoutesPermanentErrorsAndAdvancesWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("docs_dlq")
	dlqTable := nextID("cdc_dlq")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			title TEXT NOT NULL,
			body TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			title String,
			body String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityDefault)
	cfg.ClickHouse.ToastPolicy = config.ToastPolicyError
	cfg.ClickHouse.Retry.OnPermanentError = config.PermanentErrorDLQ
	cfg.ClickHouse.DLQ = config.DLQConfig{
		Enabled:  true,
		Database: chDB,
		Table:    dlqTable,
	}

	_, errCh, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	largeBody := incompressibleText(16000)

	// 1. Valid insert succeeds.
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, title, body) VALUES (1, 'v1', $1)`, table), largeBody)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	// 2. Unchanged TOAST update under REPLICA IDENTITY DEFAULT + toastPolicy=error routes to DLQ without crashing.
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET title = 'v2' WHERE id = 1`, table))
	require.NoError(t, err)

	// 3. Subsequent valid insert still flows through because watermark advances past the DLQ'd event.
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, title, body) VALUES (2, 'second', 'ok')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var dlqCnt uint64
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s WHERE target_table = ?`, chDB, dlqTable), table).Scan(&dlqCnt); qErr != nil || dlqCnt != 1 {
			return false
		}
		var targetCnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&targetCnt) == nil && targetCnt == 2
	}, 15*time.Second, 200*time.Millisecond)

	var errReason, errMsg, payload string
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT error_reason, error_message, payload FROM %s.%s WHERE target_table = ? LIMIT 1`, chDB, dlqTable), table).Scan(&errReason, &errMsg, &payload))
	assert.Equal(t, "mapping_error", errReason)
	assert.Contains(t, errMsg, "REPLICA IDENTITY FULL")
	assert.Contains(t, payload, `"title":"v2"`)

	// Target row 1 must remain intact.
	var title, body string
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT title, body FROM %s.%s FINAL WHERE id = 1`, chDB, table)).Scan(&title, &body))
	assert.Equal(t, "v1", title)
	assert.Equal(t, largeBody, body)

	select {
	case runErr := <-errCh:
		t.Fatalf("connector should not exit when routing permanent error to DLQ: %v", runErr)
	default:
	}
}
