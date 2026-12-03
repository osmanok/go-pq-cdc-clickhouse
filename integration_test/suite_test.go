//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
	"github.com/jackc/pgx/v5/pgxpool"
	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcch "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	pgUser     = "postgres"
	pgPassword = "postgres"
	pgDB       = "postgres"

	chUser     = "default"
	chPassword = "testpass"
	chDB       = "analytics"
)

var (
	sharedPG *tcpg.PostgresContainer
	sharedCH *tcch.ClickHouseContainer

	pgHost string
	pgPort int
	chAddr string

	uniqueSeq atomic.Uint64
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var err error
	sharedPG, err = tcpg.Run(ctx,
		"postgres:16-alpine",
		tcpg.WithUsername(pgUser),
		tcpg.WithPassword(pgPassword),
		tcpg.WithDatabase(pgDB),
		testcontainers.WithCmdArgs(
			"-c", "wal_level=logical",
			"-c", "max_replication_slots=20",
			"-c", "max_wal_senders=20",
		),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start postgres container: %v\n", err)
		os.Exit(1)
	}

	pgHost, err = sharedPG.Host(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to get postgres host: %v\n", err)
		_ = sharedPG.Terminate(ctx)
		os.Exit(1)
	}
	mappedPGPort, err := sharedPG.MappedPort(ctx, "5432/tcp")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to get postgres port: %v\n", err)
		_ = sharedPG.Terminate(ctx)
		os.Exit(1)
	}
	pgPort, err = strconv.Atoi(mappedPGPort.Port())
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to parse postgres port: %v\n", err)
		_ = sharedPG.Terminate(ctx)
		os.Exit(1)
	}

	sharedCH, err = startClickHouseContainer(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to start clickhouse container: %v\n", err)
		_ = sharedPG.Terminate(ctx)
		os.Exit(1)
	}

	chAddr, err = sharedCH.ConnectionHost(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to get clickhouse host: %v\n", err)
		_ = sharedCH.Terminate(ctx)
		_ = sharedPG.Terminate(ctx)
		os.Exit(1)
	}

	code := m.Run()

	termCtx, termCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer termCancel()
	_ = sharedCH.Terminate(termCtx)
	_ = sharedPG.Terminate(termCtx)
	os.Exit(code)
}

func startClickHouseContainer(ctx context.Context) (*tcch.ClickHouseContainer, error) {
	return tcch.Run(ctx,
		"clickhouse/clickhouse-server:24.8",
		tcch.WithUsername(chUser),
		tcch.WithPassword(chPassword),
		tcch.WithDatabase(chDB),
	)
}

func nextID(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, uniqueSeq.Add(1))
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func openPGPool(ctx context.Context, t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", pgUser, pgPassword, pgHost, pgPort, pgDB)
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func openCHConn(ctx context.Context, t *testing.T, addr string) driver.Conn {
	t.Helper()
	conn, err := ch.Open(&ch.Options{
		Addr: []string{addr},
		Auth: ch.Auth{
			Database: chDB,
			Username: chUser,
			Password: chPassword,
		},
		DialTimeout: 10 * time.Second,
		ReadTimeout: 30 * time.Second,
	})
	require.NoError(t, err)
	require.NoError(t, conn.Ping(ctx))
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func baseCDCConfig(t *testing.T, tableName, replicaIdentity string) config.Config {
	t.Helper()
	id := uniqueSeq.Add(1)
	statusInterval := time.Second
	return config.Config{
		CDC: cdcConfig.Config{
			Host:                 pgHost,
			Port:                 pgPort,
			Username:             pgUser,
			Password:             pgPassword,
			Database:             pgDB,
			StatusUpdateInterval: &statusInterval,
			Publication: publication.Config{
				Name:              fmt.Sprintf("pub_%s_%d", tableName, id),
				CreateIfNotExists: true,
				Operations:        publication.Operations{"INSERT", "UPDATE", "DELETE", "TRUNCATE"},
				Tables: publication.Tables{
					{
						Schema:          "public",
						Name:            tableName,
						ReplicaIdentity: replicaIdentity,
					},
				},
			},
			Slot: slot.Config{
				Name:                        fmt.Sprintf("slot_%s_%d", tableName, id),
				CreateIfNotExists:           true,
				ProtoVersion:                2,
				SlotActivityCheckerInterval: 1000,
			},
			Metric: cdcConfig.MetricConfig{
				Port: freePort(t),
			},
			Logger: cdcConfig.LoggerConfig{
				LogLevel: slog.LevelWarn,
				Logger:   logger.NewSlog(slog.LevelWarn),
			},
		},
		ClickHouse: config.ClickHouseConfig{
			Addresses: []string{chAddr},
			Protocol:  config.ProtocolNative,
			Database:  chDB,
			Username:  chUser,
			Password:  chPassword,
			Batch: config.BatchConfig{
				SizeLimit:          50,
				SnapshotSizeLimit:  100,
				ByteSizeLimit:      "4mb",
				TickerDuration:     200 * time.Millisecond,
				MaxInFlightBatches: 2,
				MaxBufferedBytes:   "32mb",
			},
			Retry: config.RetryConfig{
				MaxAttempts:     0,
				InitialInterval: 200 * time.Millisecond,
				MaxInterval:     2 * time.Second,
				Multiplier:      2.0,
			},
			TableMapping: map[string]config.TableRuleConfig{
				"public." + tableName: {
					Table: tableName,
				},
			},
		},
	}
}

func startConnectorAsync(
	ctx context.Context,
	t *testing.T,
	cfg config.Config,
	mapper chcdc.Mapper,
	opts ...clickhousecdc.Option,
) (clickhousecdc.Connector, <-chan error, func()) {
	t.Helper()
	conn, err := clickhousecdc.NewConnector(ctx, cfg, mapper, opts...)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		errCh <- conn.Start(ctx)
	}()

	readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	defer readyCancel()
	require.NoError(t, conn.WaitUntilReady(readyCtx))

	cleanup := func() {
		_ = conn.Close()
		// Wait for Start to return; tests that care about its error read errCh themselves.
		select {
		case startErr := <-errCh:
			if startErr != nil {
				t.Logf("connector Start returned during cleanup: %v", startErr)
			}
		case <-time.After(10 * time.Second):
		}
	}
	return conn, errCh, cleanup
}
