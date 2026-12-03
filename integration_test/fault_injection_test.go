//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/docker/docker/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClickHouseRestartAndWatermarkSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Dedicated ClickHouse container so pausing it does not affect other tests.
	faultCH, err := startClickHouseContainer(ctx)
	require.NoError(t, err)
	defer func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer termCancel()
		_ = faultCH.Terminate(termCtx)
	}()

	faultCHAddr, err := faultCH.ConnectionHost(ctx)
	require.NoError(t, err)

	table := nextID("fault_events")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, faultCHAddr)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			msg TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			msg String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.Addresses = []string{faultCHAddr}
	cfg.ClickHouse.DialTimeout = time.Second
	cfg.ClickHouse.ReadTimeout = 2 * time.Second
	cfg.ClickHouse.Retry.InitialInterval = 100 * time.Millisecond
	cfg.ClickHouse.Retry.MaxInterval = 500 * time.Millisecond

	_, errCh, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	// Step 1: Write initial row and confirm it reaches ClickHouse and slot advances.
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, msg) VALUES (1, 'before_outage')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	var lsnBeforeOutage string
	require.Eventually(t, func() bool {
		qErr := pg.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, cfg.CDC.Slot.Name).Scan(&lsnBeforeOutage)
		return qErr == nil && lsnBeforeOutage != ""
	}, 10*time.Second, 200*time.Millisecond)

	// Step 2: Pause ClickHouse container to simulate network/ClickHouse outage.
	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	require.NoError(t, err)
	defer func() { _ = dockerCli.Close() }()

	require.NoError(t, dockerCli.ContainerPause(ctx, faultCH.GetContainerID()))

	// Insert rows during outage and record current WAL LSN.
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, msg) VALUES (2, 'during_1'), (3, 'during_2')`, table))
	require.NoError(t, err)

	var currentPGWAL string
	require.NoError(t, pg.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&currentPGWAL))

	// Wait past ticker + statusUpdateInterval; confirmed_flush_lsn MUST NOT advance to currentPGWAL.
	time.Sleep(1500 * time.Millisecond)

	var lsnDuringOutage string
	require.NoError(t, pg.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, cfg.CDC.Slot.Name).Scan(&lsnDuringOutage))
	var advancedPastOutage bool
	require.NoError(t, pg.QueryRow(ctx, `SELECT $1::pg_lsn >= $2::pg_lsn`, lsnDuringOutage, currentPGWAL).Scan(&advancedPastOutage))
	assert.False(t, advancedPastOutage, "confirmed_flush_lsn (%s) must not advance past un-flushed WAL (%s) while ClickHouse is down", lsnDuringOutage, currentPGWAL)

	// Connector must still be alive retrying, not crashed.
	select {
	case runErr := <-errCh:
		t.Fatalf("connector exited unexpectedly during ClickHouse outage: %v", runErr)
	default:
	}

	// Step 3: Unpause ClickHouse and verify all 3 rows converge and slot catches up.
	require.NoError(t, dockerCli.ContainerUnpause(ctx, faultCH.GetContainerID()))

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 3
	}, 20*time.Second, 250*time.Millisecond)

	require.Eventually(t, func() bool {
		var lsnAfter string
		if qErr := pg.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, cfg.CDC.Slot.Name).Scan(&lsnAfter); qErr != nil {
			return false
		}
		var caughtUp bool
		_ = pg.QueryRow(ctx, `SELECT $1::pg_lsn >= $2::pg_lsn`, lsnAfter, currentPGWAL).Scan(&caughtUp)
		return caughtUp
	}, 15*time.Second, 250*time.Millisecond)
}
