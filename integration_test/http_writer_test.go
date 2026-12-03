//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// httpCHAddr returns the host:port of the shared ClickHouse HTTP interface.
func httpCHAddr(ctx context.Context, t *testing.T) string {
	t.Helper()
	httpPort, err := sharedCH.MappedPort(ctx, "8123/tcp")
	require.NoError(t, err)
	chHost, err := sharedCH.Host(ctx)
	require.NoError(t, err)
	return chHost + ":" + httpPort.Port()
}

// chAddrFor returns the shared ClickHouse address for protocol.
func chAddrFor(ctx context.Context, t *testing.T, protocol config.Protocol) string {
	t.Helper()
	if protocol == config.ProtocolHTTP {
		return httpCHAddr(ctx, t)
	}
	return chAddr
}

// protocol: http runs through the same NativeWriter as native, over the
// clickhouse-go HTTP client.
func TestHTTPProtocolLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	var err error
	httpAddr := httpCHAddr(ctx, t)

	table := nextID("users_http")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			email TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			email String,
			created_at DateTime64(6, 'UTC'),
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.Protocol = config.ProtocolHTTP
	cfg.ClickHouse.Addresses = []string{httpAddr}
	cfg.ClickHouse.Compression = config.CompressionGZIP

	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, email, created_at) VALUES
		(1, 'alice@http.dev', '2026-12-03 10:00:00.123456+00'),
		(2, 'bob@http.dev', '2026-12-03 11:00:00+00')`, table))
	require.NoError(t, err)

	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET email = 'alice.v2@http.dev' WHERE id = 1`, table))
	require.NoError(t, err)

	// PK update + delete
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET id = 20 WHERE id = 2`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, email, created_at) VALUES (3, 'drop@http.dev', now())`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id = 3`, table))
	require.NoError(t, err)

	type row struct {
		ID        int64
		Email     string
		CreatedAt time.Time
	}

	var got []row
	require.Eventually(t, func() bool {
		rows, qErr := chClient.Query(ctx, fmt.Sprintf(`SELECT id, email, created_at FROM %s.%s FINAL ORDER BY id`, chDB, table))
		if qErr != nil {
			return false
		}
		defer func() { _ = rows.Close() }()

		got = nil
		for rows.Next() {
			var r row
			if sErr := rows.Scan(&r.ID, &r.Email, &r.CreatedAt); sErr != nil {
				return false
			}
			got = append(got, r)
		}
		return len(got) == 2 && got[0].Email == "alice.v2@http.dev" && got[1].ID == 20
	}, 15*time.Second, 200*time.Millisecond)

	assert.Equal(t, int64(1), got[0].ID)
	assert.Equal(t, "2026-12-03 10:00:00.123456", got[0].CreatedAt.UTC().Format("2006-01-02 15:04:05.000000"))
	assert.Equal(t, "bob@http.dev", got[1].Email)
}

// Over HTTP, server exceptions reach the writer as clickhouse-go text errors.
// The writer must still recognise a schema error (to refresh its column cache)
// and a permanent error (not to retry it).
func TestHTTPServerErrorsAreClassified(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	chClient := openCHConn(ctx, t, chAddr)
	table := nextID("http_err")
	require.NoError(t, chClient.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (id Int64) ENGINE = MergeTree ORDER BY id`, chDB, table)))

	var cfg config.ClickHouseConfig
	cfg.Addresses = []string{httpCHAddr(ctx, t)}
	cfg.Protocol = config.ProtocolHTTP
	cfg.Database = chDB
	cfg.Username = chUser
	cfg.Password = chPassword
	cfg.SetDefault()
	cli, err := clickhouse.NewClient(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	insert := func(query string, row ...any) error {
		b, pErr := cli.PrepareBatch(ctx, query)
		if pErr != nil {
			return pErr
		}
		if aErr := b.Append(row...); aErr != nil {
			_ = b.Abort()
			return aErr
		}
		return b.Send()
	}

	noColumn := insert(fmt.Sprintf("INSERT INTO %s.%s (id, missing)", chDB, table), int64(1), "x")
	require.Error(t, noColumn)
	assert.True(t, writer.IsSchemaError(noColumn), "unknown column over HTTP must be a schema error: %v", noColumn)
	assert.False(t, writer.IsRetryable(ctx, noColumn))

	noTable := insert(fmt.Sprintf("INSERT INTO %s.%s (id)", chDB, table+"_absent"), int64(1))
	require.Error(t, noTable)
	assert.True(t, writer.IsSchemaError(noTable), "unknown table over HTTP must be a schema error: %v", noTable)
}
