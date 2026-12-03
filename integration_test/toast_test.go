//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func incompressibleText(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	rng := rand.New(rand.NewPCG(42, 99))
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = alphabet[rng.IntN(len(alphabet))]
	}
	return string(buf)
}

func TestToastHandling(t *testing.T) {
	largeBody := incompressibleText(16000) // ~16 KB incompressible -> forces PostgreSQL TOAST storage

	t.Run("REPLICA IDENTITY FULL preserves unchanged TOAST column", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		table := nextID("docs_toast_full")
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

		cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
		_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
		defer stop()

		_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, title, body) VALUES (1, 'v1', $1)`, table), largeBody)
		require.NoError(t, err)
		_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET title = 'v2' WHERE id = 1`, table))
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			var title, body string
			qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT title, body FROM %s.%s FINAL WHERE id = 1`, chDB, table)).Scan(&title, &body)
			return qErr == nil && title == "v2" && body == largeBody
		}, 15*time.Second, 200*time.Millisecond)
	})

	t.Run("REPLICA IDENTITY DEFAULT with toastPolicy=error halts without corrupting CH row", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()

		table := nextID("docs_toast_err")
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

		conn, err := clickhousecdc.NewConnector(ctx, cfg, nil)
		require.NoError(t, err)
		errCh := make(chan error, 1)
		go func() { errCh <- conn.Start(ctx) }()
		defer func() { _ = conn.Close() }()

		readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
		defer readyCancel()
		require.NoError(t, conn.WaitUntilReady(readyCtx))

		_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, title, body) VALUES (1, 'v1', $1)`, table), largeBody)
		require.NoError(t, err)

		// Wait until initial insert arrives in ClickHouse.
		require.Eventually(t, func() bool {
			var cnt uint64
			return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
		}, 15*time.Second, 200*time.Millisecond)

		// Now update non-TOAST column; connector must halt with TOAST error.
		_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET title = 'v2' WHERE id = 1`, table))
		require.NoError(t, err)

		select {
		case runErr := <-errCh:
			require.Error(t, runErr)
			assert.Contains(t, runErr.Error(), "REPLICA IDENTITY FULL")
		case <-time.After(15 * time.Second):
			t.Fatal("expected connector to halt on unchanged TOAST column")
		}

		// Verify existing ClickHouse row still has intact body.
		var title, body string
		require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT title, body FROM %s.%s FINAL WHERE id = 1`, chDB, table)).Scan(&title, &body))
		assert.Equal(t, "v1", title)
		assert.Equal(t, largeBody, body)
	})
}
