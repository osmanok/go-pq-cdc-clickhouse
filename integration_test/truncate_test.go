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

func TestTruncateBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("orders_truncate")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			note TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			note String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.TruncatePolicy = config.TruncatePolicyTruncateTable
	// Large ticker so initial inserts remain buffered when TRUNCATE arrives.
	cfg.ClickHouse.Batch.SizeLimit = 100
	cfg.ClickHouse.Batch.TickerDuration = 5 * time.Second

	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	// Insert pre-truncate rows, immediately TRUNCATE, then insert post-truncate row.
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, note) SELECT g, 'before' FROM generate_series(1, 20) AS g`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`TRUNCATE TABLE public.%s`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, note) VALUES (999, 'after')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt); qErr != nil {
			return false
		}
		if cnt != 1 {
			return false
		}
		var id int64
		var note string
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT id, note FROM %s.%s FINAL LIMIT 1`, chDB, table)).Scan(&id, &note); qErr != nil {
			return false
		}
		return id == 999 && note == "after"
	}, 15*time.Second, 200*time.Millisecond)

	var total uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&total))
	assert.Equal(t, uint64(1), total)
}
