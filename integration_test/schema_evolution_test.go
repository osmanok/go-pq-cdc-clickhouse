//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAutoCreateTableAndGenerateDDL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("auto_users")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			email TEXT NOT NULL,
			balance NUMERIC(18, 2) NOT NULL DEFAULT 0
		)`, table))
	require.NoError(t, err)

	// Do NOT pre-create the ClickHouse table; let autoCreateTable create it.
	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	rule := cfg.ClickHouse.TableMapping["public."+table]
	rule.AutoCreateTable = true
	cfg.ClickHouse.TableMapping["public."+table] = rule

	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	// Verify DDL generation matches introspected table.
	pgInfo, err := clickhouse.IntrospectPGTable(ctx, cfg.CDC.DSN(), "public", table)
	require.NoError(t, err)
	resolved, ok := cfg.ClickHouse.ResolveTableRule("public", table)
	require.True(t, ok)
	ddl := clickhouse.GenerateCreateTableDDL(clickhouse.CreateTableOptions{
		Database:        resolved.Database,
		Table:           resolved.Table,
		MetadataColumns: cfg.ClickHouse.MetadataColumns,
		Rule:            resolved,
		Source:          pgInfo,
	})
	assert.Contains(t, ddl, "`balance` Decimal(18, 2)")
	assert.Equal(t, []string{"id"}, pgInfo.PrimaryKeys)
	assert.Contains(t, ddl, "ORDER BY (`id`)")

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, email, balance) VALUES (1, 'auto@test.io', 42.50)`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET email = 'auto2@test.io' WHERE id = 1`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var email string
		qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT email FROM %s.%s FINAL WHERE id = 1`, chDB, table)).Scan(&email)
		return qErr == nil && email == "auto2@test.io"
	}, 15*time.Second, 200*time.Millisecond)
}

func TestSchemaEvolutionAddColumn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("evo_add")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			name String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.SchemaEvolution.Mode = config.SchemaEvolutionAddColumn

	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'initial')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	// Add a new column in PostgreSQL and insert a row using it.
	_, err = pg.Exec(ctx, fmt.Sprintf(`ALTER TABLE public.%s ADD COLUMN extra_tag TEXT`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name, extra_tag) VALUES (2, 'second', 'v2')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var tag *string
		qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT extra_tag FROM %s.%s FINAL WHERE id = 2`, chDB, table)).Scan(&tag)
		return qErr == nil && tag != nil && *tag == "v2"
	}, 15*time.Second, 200*time.Millisecond)
}

func TestSchemaEvolutionStrictFailsOnDrift(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("evo_strict")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			name String,
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.SchemaEvolution.Mode = config.SchemaEvolutionStrict

	conn, err := clickhousecdc.NewConnector(ctx, cfg, nil)
	require.NoError(t, err)
	errCh := make(chan error, 1)
	go func() { errCh <- conn.Start(ctx) }()
	defer func() { _ = conn.Close() }()

	readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	defer readyCancel()
	require.NoError(t, conn.WaitUntilReady(readyCtx))

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name) VALUES (1, 'ok')`, table))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	// Alter PG schema; next WAL event emits *format.Relation which strict mode must reject.
	_, err = pg.Exec(ctx, fmt.Sprintf(`ALTER TABLE public.%s ADD COLUMN unexpected_col TEXT`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, name, unexpected_col) VALUES (2, 'bad', 'drift')`, table))
	require.NoError(t, err)

	select {
	case runErr := <-errCh:
		require.Error(t, runErr)
		assert.Contains(t, runErr.Error(), "schema drift (strict)")
	case <-time.After(15 * time.Second):
		t.Fatal("expected connector to halt on strict schema drift")
	}
}
