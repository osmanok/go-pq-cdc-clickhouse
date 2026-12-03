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

func TestAppendOnlyChangelog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("orders_append")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			status TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			status Nullable(String),
			_op LowCardinality(String),
			_lsn UInt64,
			_commit_lsn UInt64,
			_xid UInt32,
			_event_time DateTime64(6, 'UTC')
		)
		ENGINE = MergeTree()
		ORDER BY (_lsn, id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.SyncMode = config.SyncModeAppendOnly
	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, status) VALUES (1, 'created')`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET status = 'paid' WHERE id = 1`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id = 1`, table))
	require.NoError(t, err)

	type logRow struct {
		ID        int64
		Status    *string
		Op        string
		LSN       uint64
		CommitLSN uint64
		XID       uint32
		EventTime time.Time
	}

	var got []logRow
	require.Eventually(t, func() bool {
		rows, qErr := chClient.Query(ctx, fmt.Sprintf(`
			SELECT id, status, _op, _lsn, _commit_lsn, _xid, _event_time
			FROM %s.%s
			ORDER BY _lsn`, chDB, table))
		if qErr != nil {
			return false
		}
		defer func() { _ = rows.Close() }()

		got = nil
		for rows.Next() {
			var r logRow
			if sErr := rows.Scan(&r.ID, &r.Status, &r.Op, &r.LSN, &r.CommitLSN, &r.XID, &r.EventTime); sErr != nil {
				return false
			}
			got = append(got, r)
		}
		return len(got) == 3
	}, 15*time.Second, 200*time.Millisecond)

	assert.Equal(t, "c", got[0].Op)
	assert.Equal(t, "created", *got[0].Status)
	assert.Equal(t, "u", got[1].Op)
	assert.Equal(t, "paid", *got[1].Status)
	assert.Equal(t, "d", got[2].Op)

	for _, r := range got {
		assert.Greater(t, r.LSN, uint64(0))
		assert.Greater(t, r.CommitLSN, uint64(0))
		assert.Greater(t, r.XID, uint32(0))
		assert.False(t, r.EventTime.IsZero())
	}
}
