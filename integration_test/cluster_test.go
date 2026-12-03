//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcch "github.com/testcontainers/testcontainers-go/modules/clickhouse"
)

const clusterKeeperXML = `<clickhouse>
    <keeper_server>
        <tcp_port>9181</tcp_port>
        <server_id>1</server_id>
        <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
        <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
        <coordination_settings>
            <operation_timeout_ms>10000</operation_timeout_ms>
            <session_timeout_ms>30000</session_timeout_ms>
            <raft_logs_level>warning</raft_logs_level>
        </coordination_settings>
        <raft_configuration>
            <server>
                <id>1</id>
                <hostname>localhost</hostname>
                <port>9234</port>
            </server>
        </raft_configuration>
    </keeper_server>
    <zookeeper>
        <node>
            <host>127.0.0.1</host>
            <port>9181</port>
        </node>
    </zookeeper>
    <remote_servers>
        <test_cluster>
            <shard>
                <internal_replication>true</internal_replication>
                <replica>
                    <host>127.0.0.1</host>
                    <port>9000</port>
                    <user>default</user>
                    <password>testpass</password>
                </replica>
            </shard>
        </test_cluster>
    </remote_servers>
    <macros>
        <shard>01</shard>
        <replica>01</replica>
    </macros>
</clickhouse>
`

func TestClusteredReplicatedAndDistributed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	clusterCH, err := tcch.Run(ctx,
		"clickhouse/clickhouse-server:24.8",
		tcch.WithUsername(chUser),
		tcch.WithPassword(chPassword),
		tcch.WithDatabase(chDB),
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader:            strings.NewReader(clusterKeeperXML),
			ContainerFilePath: "/etc/clickhouse-server/config.d/cluster.xml",
			FileMode:          0o644,
		}),
	)
	require.NoError(t, err)
	defer func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer termCancel()
		_ = clusterCH.Terminate(termCtx)
	}()

	clusterCHAddr, err := clusterCH.ConnectionHost(ctx)
	require.NoError(t, err)

	table := nextID("cluster_users")
	distTable := table + "_dist"
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, clusterCHAddr)

	_, err = pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			email TEXT NOT NULL
		)`, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.Addresses = []string{clusterCHAddr}
	cfg.ClickHouse.Cluster = "test_cluster"

	pgInfo, err := clickhouse.IntrospectPGTable(ctx, cfg.CDC.DSN(), "public", table)
	require.NoError(t, err)
	require.Equal(t, []string{"id"}, pgInfo.PrimaryKeys)
	resolved, ok := cfg.ClickHouse.ResolveTableRule("public", table)
	require.True(t, ok)

	localDDL := clickhouse.GenerateCreateTableDDL(clickhouse.CreateTableOptions{
		Database:        chDB,
		Table:           table,
		Cluster:         "test_cluster",
		SyncMode:        resolved.SyncMode,
		Replicated:      true,
		MetadataColumns: cfg.ClickHouse.MetadataColumns,
		Rule:            resolved,
		Source:          pgInfo,
	})
	assert.Contains(t, localDDL, "ORDER BY (`id`)")
	distDDL := clickhouse.GenerateDistributedTableDDL(chDB, table, distTable, "test_cluster", "cityHash64(id)")

	require.NoError(t, chClient.Exec(ctx, localDDL))
	require.NoError(t, chClient.Exec(ctx, distDDL))

	_, errCh, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, email) VALUES (1, 'c1@cluster.dev'), (2, 'c2@cluster.dev')`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET email = 'c1.v2@cluster.dev' WHERE id = 1`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id = 2`, table))
	require.NoError(t, err)

	var lastErr string
	okConv := assert.Eventually(t, func() bool {
		select {
		case runErr := <-errCh:
			lastErr = fmt.Sprintf("connector exited: %v", runErr)
			return false
		default:
		}
		var localCnt, localFinalCnt, distRawCnt uint64
		_ = chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s`, chDB, table)).Scan(&localCnt)
		_ = chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&localFinalCnt)
		_ = chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s`, chDB, distTable)).Scan(&distRawCnt)

		var cnt uint64
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s SETTINGS final = 1`, chDB, distTable)).Scan(&cnt); qErr != nil {
			lastErr = fmt.Sprintf("localRaw=%d localFinal=%d distRaw=%d queryErr=%v", localCnt, localFinalCnt, distRawCnt, qErr)
			return false
		}
		if cnt != 1 {
			lastErr = fmt.Sprintf("localRaw=%d localFinal=%d distRaw=%d expected count=1, got %d", localCnt, localFinalCnt, distRawCnt, cnt)
			return false
		}
		var email string
		if qErr := chClient.QueryRow(ctx, fmt.Sprintf(`SELECT email FROM %s.%s WHERE id = 1 SETTINGS final = 1`, chDB, distTable)).Scan(&email); qErr != nil {
			lastErr = qErr.Error()
			return false
		}
		if email != "c1.v2@cluster.dev" {
			lastErr = fmt.Sprintf("expected email c1.v2@cluster.dev, got %q", email)
			return false
		}
		return true
	}, 20*time.Second, 250*time.Millisecond)
	require.True(t, okConv, "cluster distributed convergence failed: %s", lastErr)

	// Verify table engine is ReplicatedReplacingMergeTree
	var engine string
	require.NoError(t, chClient.QueryRow(ctx, `SELECT engine FROM system.tables WHERE database = ? AND name = ?`, chDB, table).Scan(&engine))
	assert.Equal(t, "ReplicatedReplacingMergeTree", engine)
}
