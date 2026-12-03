//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/require"
)

func BenchmarkNativeWriterThroughput(b *testing.B) {
	ctx := context.Background()
	table := nextID("bench_events")
	chClient, err := clickhouse.NewClient(ctx, config.ClickHouseConfig{
		Addresses:    []string{chAddr},
		Protocol:     config.ProtocolNative,
		Database:     chDB,
		Username:     chUser,
		Password:     chPassword,
		Compression:  config.CompressionLZ4,
		DialTimeout:  10 * time.Second,
		ReadTimeout:  30 * time.Second,
		MaxOpenConns: 4,
		MaxIdleConns: 2,
	})
	require.NoError(b, err)
	defer func() { _ = chClient.Close() }()

	require.NoError(b, chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			name String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table)))

	var cfg config.ClickHouseConfig
	cfg.Addresses = []string{chAddr}
	cfg.Database = chDB
	cfg.Username = chUser
	cfg.Password = chPassword
	cfg.SetDefault()

	w := writer.NewNativeWriter(chClient, nil, cfg, "bench_slot", nil)

	const batchSize = 1000
	actions := make([]clickhouse.Action, batchSize)
	for i := range actions {
		actions[i] = clickhouse.Action{
			Type:    clickhouse.ActionInsert,
			Values:  map[string]any{"id": int64(i), "name": "benchmark_user"},
			Version: uint64(i + 1),
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, wErr := w.WriteBatch(ctx, &clickhouse.Batch{
			Database: chDB,
			Table:    table,
			FirstLSN: pq.LSN(i*batchSize + 1),
			LastLSN:  pq.LSN((i + 1) * batchSize),
			Actions:  actions,
		})
		require.NoError(b, wErr)
	}
}
