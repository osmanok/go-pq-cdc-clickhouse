//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotAndLiveCDCHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	table := nextID("items_initial")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			val TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, val)
		SELECT g, 'init_' || g::text
		FROM generate_series(1, 500) AS g`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			val String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.CDC.Snapshot = cdcConfig.SnapshotConfig{
		Enabled:           true,
		Mode:              cdcConfig.SnapshotModeInitial,
		ChunkSize:         100,
		ClaimTimeout:      30 * time.Second,
		HeartbeatInterval: 2 * time.Second,
	}
	cfg.ClickHouse.Batch.SnapshotSizeLimit = 120

	// Start connector and immediately run concurrent mutations while snapshot executes.
	conn, errCh, stop := func() (clickhousecdc.Connector, <-chan error, func()) {
		c, err := clickhousecdc.NewConnector(ctx, cfg, nil)
		require.NoError(t, err)
		chErr := make(chan error, 1)
		go func() { chErr <- c.Start(ctx) }()
		return c, chErr, func() {
			_ = c.Close()
			// Only wait for Start to return; its error is not under test here.
			select {
			case startErr := <-chErr:
				if startErr != nil {
					t.Logf("connector Start returned during cleanup: %v", startErr)
				}
			case <-time.After(10 * time.Second):
			}
		}
	}()
	defer stop()

	var mutWG sync.WaitGroup
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		time.Sleep(150 * time.Millisecond)
		for i := 1; i <= 50; i++ {
			_, _ = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET val = 'updated_' || $1::text WHERE id = $1`, table), i)
		}
		_, _ = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, val) SELECT g, 'live_' || g::text FROM generate_series(501, 550) AS g`, table))
		_, _ = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id BETWEEN 481 AND 500`, table))
	}()

	readyCtx, readyCancel := context.WithTimeout(ctx, 45*time.Second)
	defer readyCancel()
	require.NoError(t, conn.WaitUntilReady(readyCtx))
	mutWG.Wait()

	// Ensure no startup error happened.
	select {
	case err := <-errCh:
		require.NoError(t, err)
	default:
	}

	require.Eventually(t, func() bool {
		var cnt uint64
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt); qErr != nil {
			return false
		}
		if cnt != 530 {
			return false
		}
		var updatedCnt uint64
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL WHERE id <= 50 AND startsWith(val, 'updated_')`, chDB, table)).Scan(&updatedCnt); qErr != nil {
			return false
		}
		return updatedCnt == 50
	}, 20*time.Second, 250*time.Millisecond)
}

func TestSnapshotOnlyMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("items_snap_only")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			val TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, val)
		SELECT g, 'row_' || g::text
		FROM generate_series(1, 300) AS g`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			val String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityDefault)
	cfg.CDC.Snapshot = cdcConfig.SnapshotConfig{
		Enabled:           true,
		Mode:              cdcConfig.SnapshotModeSnapshotOnly,
		ID:                "snap_only_" + table,
		ChunkSize:         80,
		ClaimTimeout:      30 * time.Second,
		HeartbeatInterval: 2 * time.Second,
		Tables: publication.Tables{
			{Schema: "public", Name: table, ReplicaIdentity: publication.ReplicaIdentityDefault},
		},
	}
	// Make SnapshotSizeLimit larger than remainder (300 % 1000 != 0) to prove tail batch flushes on exit.
	cfg.ClickHouse.Batch.SnapshotSizeLimit = 1000
	cfg.ClickHouse.Batch.TickerDuration = 30 * time.Second

	conn, err := clickhousecdc.NewConnector(ctx, cfg, nil)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.NoError(t, conn.Start(ctx))

	var cnt uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt))
	assert.Equal(t, uint64(300), cnt)
}

func TestSnapshotOnlyMultiPod(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	table := nextID("items_multipod")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			val TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, val)
		SELECT g, 'mp_' || g::text
		FROM generate_series(1, 600) AS g`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			val String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	snapID := "multipod_" + table
	makePodCfg := func(instanceID string) config.Config {
		cfg := baseCDCConfig(t, table, publication.ReplicaIdentityDefault)
		cfg.CDC.Snapshot = cdcConfig.SnapshotConfig{
			Enabled:           true,
			Mode:              cdcConfig.SnapshotModeSnapshotOnly,
			ID:                snapID,
			InstanceID:        instanceID,
			ChunkSize:         60,
			ClaimTimeout:      30 * time.Second,
			HeartbeatInterval: 2 * time.Second,
			Tables: publication.Tables{
				{Schema: "public", Name: table, ReplicaIdentity: publication.ReplicaIdentityDefault},
			},
		}
		cfg.ClickHouse.Batch.SnapshotSizeLimit = 1000
		cfg.ClickHouse.Batch.TickerDuration = 30 * time.Second
		return cfg
	}

	c1, err := clickhousecdc.NewConnector(ctx, makePodCfg("pod-1"), nil)
	require.NoError(t, err)
	defer func() { _ = c1.Close() }()

	c2, err := clickhousecdc.NewConnector(ctx, makePodCfg("pod-2"), nil)
	require.NoError(t, err)
	defer func() { _ = c2.Close() }()

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() { defer wg.Done(); errs[0] = c1.Start(ctx) }()
	go func() { defer wg.Done(); errs[1] = c2.Start(ctx) }()
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])

	var cnt uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt))
	assert.Equal(t, uint64(600), cnt)
}

// Every snapshot row carries the snapshot LSN. With deduplication active (as on
// every Replicated*MergeTree), full snapshot batches of one table must not
// share an insert_deduplication_token, or all but the first are dropped.
func TestSnapshotBatchesSurviveInsertDeduplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("items_dedup")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`CREATE TABLE public.%s (id BIGINT PRIMARY KEY, val TEXT NOT NULL)`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, val)
		SELECT g, 'row_' || g::text FROM generate_series(1, 300) AS g`, table))
	require.NoError(t, err)

	// non_replicated_deduplication_window turns on the block deduplication
	// that replicated tables have by default.
	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			val String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)
		SETTINGS non_replicated_deduplication_window = 1000`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityDefault)
	cfg.CDC.Snapshot = cdcConfig.SnapshotConfig{
		Enabled:           true,
		Mode:              cdcConfig.SnapshotModeSnapshotOnly,
		ID:                "snap_dedup_" + table,
		ChunkSize:         1000,
		ClaimTimeout:      30 * time.Second,
		HeartbeatInterval: 2 * time.Second,
		Tables: publication.Tables{
			{Schema: "public", Name: table, ReplicaIdentity: publication.ReplicaIdentityDefault},
		},
	}
	// Three full batches of 100 rows: identical LSN range and row count.
	cfg.ClickHouse.Batch.SnapshotSizeLimit = 100
	cfg.ClickHouse.Batch.TickerDuration = 30 * time.Second

	conn, err := clickhousecdc.NewConnector(ctx, cfg, nil)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.Start(ctx))

	var cnt uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt))
	assert.Equal(t, uint64(300), cnt)
}
