//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamedTransactionRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("tx_abort")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	// Force PostgreSQL logical decoding to stream small transactions (proto_version=2).
	_, err := pg.Exec(ctx, `ALTER SYSTEM SET logical_decoding_work_mem = '64kB'`)
	require.NoError(t, err)
	_, err = pg.Exec(ctx, `SELECT pg_reload_conf()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.Exec(context.Background(), `ALTER SYSTEM RESET logical_decoding_work_mem`)
		_, _ = pg.Exec(context.Background(), `SELECT pg_reload_conf()`)
	})

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			payload TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			payload String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	// 1. Large streamed transaction that rolls back completely.
	tx, err := pg.Begin(ctx)
	require.NoError(t, err)
	pad := strings.Repeat("x", 1024)
	for i := 1; i <= 250; i++ {
		_, err = tx.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, payload) VALUES ($1, $2)`, table), i, pad)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Rollback(ctx))

	// 2. Transaction with SAVEPOINT rollback + 1 committed row.
	tx2, err := pg.Begin(ctx)
	require.NoError(t, err)
	_, err = tx2.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, payload) VALUES (1000, 'keep')`, table))
	require.NoError(t, err)
	_, err = tx2.Exec(ctx, `SAVEPOINT sp1`)
	require.NoError(t, err)
	for i := 2001; i <= 2150; i++ {
		_, err = tx2.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, payload) VALUES ($1, $2)`, table), i, pad)
		require.NoError(t, err)
	}
	_, err = tx2.Exec(ctx, `ROLLBACK TO SAVEPOINT sp1`)
	require.NoError(t, err)
	require.NoError(t, tx2.Commit(ctx))

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	var id int64
	var payload string
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT id, payload FROM %s.%s FINAL LIMIT 1`, chDB, table)).Scan(&id, &payload))
	assert.Equal(t, int64(1000), id)
	assert.Equal(t, "keep", payload)
}

// Over HTTP the token travels through database/sql, so both protocols are checked.
func TestAppendOnlyDedupOnRetry(t *testing.T) {
	for _, protocol := range []config.Protocol{config.ProtocolNative, config.ProtocolHTTP} {
		t.Run(string(protocol), func(t *testing.T) { testAppendOnlyDedupOnRetry(t, protocol) })
	}
}

func testAppendOnlyDedupOnRetry(t *testing.T, protocol config.Protocol) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	table := nextID("dedup_append")
	chClient := openCHConn(ctx, t, chAddr)

	err := chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			note String,
			_op LowCardinality(String),
			_lsn UInt64
		)
		ENGINE = MergeTree()
		ORDER BY (_lsn, id)
		SETTINGS non_replicated_deduplication_window = 100`, chDB, table))
	require.NoError(t, err)

	var cfg config.ClickHouseConfig
	cfg.Addresses = []string{chAddrFor(ctx, t, protocol)}
	cfg.Protocol = protocol
	cfg.Database = chDB
	cfg.Username = chUser
	cfg.Password = chPassword
	cfg.SetDefault()

	cli, err := clickhouse.NewClient(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	w := writer.NewNativeWriter(cli, nil, cfg, "dedup_slot", nil)
	batch := &clickhouse.Batch{
		Database: chDB,
		Table:    table,
		FirstLSN: pq.LSN(500),
		LastLSN:  pq.LSN(501),
		Actions: []clickhouse.Action{
			{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1), "note": "a", "_op": "c", "_lsn": uint64(500)}},
			{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(2), "note": "b", "_op": "c", "_lsn": uint64(501)}},
		},
	}

	res1, err := w.WriteBatch(ctx, batch)
	require.NoError(t, err)
	assert.NotEmpty(t, res1.DedupToken)

	// Replay the exact same batch with the same insert_deduplication_token.
	res2, err := w.WriteBatch(ctx, batch)
	require.NoError(t, err)
	assert.Equal(t, res1.DedupToken, res2.DedupToken)

	var cnt uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s`, chDB, table)).Scan(&cnt))
	assert.Equal(t, uint64(2), cnt, "ClickHouse deduplication window should discard identical retry block")
}
