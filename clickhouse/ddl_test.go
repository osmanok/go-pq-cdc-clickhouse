package clickhouse

import (
	"context"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ddlMockRows struct {
	cols [][3]string
	idx  int
}

func (r *ddlMockRows) Next() bool {
	if r.idx >= len(r.cols) {
		return false
	}
	r.idx++
	return true
}

func (r *ddlMockRows) Scan(dest ...any) error {
	row := r.cols[r.idx-1]
	*(dest[0].(*string)) = row[0]
	*(dest[1].(*string)) = row[1]
	*(dest[2].(*string)) = row[2]
	return nil
}

func (r *ddlMockRows) ScanStruct(any) error             { return nil }
func (r *ddlMockRows) ColumnTypes() []driver.ColumnType { return nil }
func (r *ddlMockRows) Totals(...any) error              { return nil }
func (r *ddlMockRows) Columns() []string                { return nil }
func (r *ddlMockRows) Close() error                     { return nil }
func (r *ddlMockRows) Err() error                       { return nil }

type ddlMockClient struct {
	cols        [][3]string
	execQueries []string
}

func (c *ddlMockClient) Ping(context.Context) error { return nil }
func (c *ddlMockClient) Close() error               { return nil }
func (c *ddlMockClient) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return nil, nil
}
func (c *ddlMockClient) Query(context.Context, string, ...any) (driver.Rows, error) {
	return &ddlMockRows{cols: c.cols}, nil
}
func (c *ddlMockClient) Exec(_ context.Context, query string, _ ...any) error {
	c.execQueries = append(c.execQueries, query)
	if strings.Contains(query, "ADD COLUMN") {
		c.cols = append(c.cols, [3]string{"extra_tag", "Nullable(String)", ""})
	}
	return nil
}

func TestPGTypeToClickHouse(t *testing.T) {
	// NUMERIC(18, 4) -> ((18 << 16) | 4) + 4 = 1179652
	typmod := int32((18<<16)|4) + 4
	assert.Equal(t, "Decimal(18, 4)", PGTypeToClickHouse(pgtype.NumericOID, typmod, false))
	assert.Equal(t, "Nullable(Decimal(18, 4))", PGTypeToClickHouse(pgtype.NumericOID, typmod, true))
	assert.Equal(t, "String", PGTypeToClickHouse(pgtype.NumericOID, -1, false))

	assert.Equal(t, "Int64", PGTypeToClickHouse(pgtype.Int8OID, -1, false))
	assert.Equal(t, "Nullable(String)", PGTypeToClickHouse(pgtype.TextOID, -1, true))
	assert.Equal(t, "UUID", PGTypeToClickHouse(pgtype.UUIDOID, -1, false))
	assert.Equal(t, "Date32", PGTypeToClickHouse(pgtype.DateOID, -1, false))
	assert.Equal(t, "DateTime64(6, 'UTC')", PGTypeToClickHouse(pgtype.TimestamptzOID, -1, false))
	assert.Equal(t, "Array(Int32)", PGTypeToClickHouse(pgtype.Int4ArrayOID, -1, true))
}

func TestGenerateCreateAndDistributedDDL(t *testing.T) {
	src := &PGTableInfo{
		Schema:      "public",
		Table:       "users",
		PrimaryKeys: []string{"id"},
		Columns: []PGColumnInfo{
			{Name: "id", OID: pgtype.Int8OID, TypeModifier: -1, NotNull: true, IsPrimaryKey: true},
			{Name: "email", OID: pgtype.TextOID, TypeModifier: -1, NotNull: true},
			{Name: "full_name", OID: pgtype.TextOID, TypeModifier: -1, NotNull: false},
			{Name: "secret", OID: pgtype.TextOID, TypeModifier: -1, NotNull: false},
		},
	}

	rule := config.ResolvedTableRule{
		Database:       "analytics",
		Table:          "users",
		SyncMode:       config.SyncModeReplacing,
		ColumnMapping:  map[string]string{"full_name": "name"},
		ExcludeColumns: map[string]struct{}{"secret": {}},
	}

	ddl := GenerateCreateTableDDL(CreateTableOptions{
		Database:   "analytics",
		Table:      "users",
		Cluster:    "prod_ch",
		Replicated: true,
		Rule:       rule,
		Source:     src,
	})
	assert.Contains(t, ddl, "CREATE TABLE IF NOT EXISTS `analytics`.`users` ON CLUSTER `prod_ch`")
	assert.Contains(t, ddl, "`name` Nullable(String)")
	assert.NotContains(t, ddl, "secret")
	assert.Contains(t, ddl, "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/analytics/users', '{replica}', `_version`, `_is_deleted`)")
	assert.Contains(t, ddl, "ORDER BY (`id`)")

	dist := GenerateDistributedTableDDL("analytics", "users", "users_dist", "prod_ch", "cityHash64(id)")
	assert.Contains(t, dist, "ENGINE = Distributed(`prod_ch`, `analytics`, `users`, cityHash64(id));")

	appendDDL := GenerateCreateTableDDL(CreateTableOptions{
		Database: "analytics",
		Table:    "users_log",
		SyncMode: config.SyncModeAppendOnly,
		Rule:     rule,
		Source:   src,
	})
	assert.Contains(t, appendDDL, "ENGINE = MergeTree()")
	assert.Contains(t, appendDDL, "PARTITION BY toYYYYMM(`_event_time`)")
	assert.Contains(t, appendDDL, "ORDER BY (`_event_time`, `id`, `_lsn`)")
}

func TestHandleRelationSchemaEvolution(t *testing.T) {
	rel := &format.Relation{
		Namespace: "public",
		Name:      "users",
		Columns: []tuple.RelationColumn{
			{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			{Name: "extra_tag", DataType: pgtype.TextOID},
		},
	}
	rule := config.ResolvedTableRule{Database: "analytics", Table: "users"}

	t.Run("strict fails on missing CH column", func(t *testing.T) {
		cli := &ddlMockClient{
			cols: [][3]string{
				{"id", "Int64", ""},
				{"_version", "UInt64", ""},
				{"_is_deleted", "UInt8", ""},
			},
		}
		inspector := NewSchemaInspector(cli)
		var cfg config.ClickHouseConfig
		cfg.SetDefault()
		cfg.SchemaEvolution.Mode = config.SchemaEvolutionStrict

		err := HandleRelationSchemaEvolution(context.Background(), inspector, cli, rel, rule, cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "extra_tag")
	})

	t.Run("add_column executes ALTER TABLE ADD COLUMN", func(t *testing.T) {
		cli := &ddlMockClient{
			cols: [][3]string{
				{"id", "Int64", ""},
				{"_version", "UInt64", ""},
				{"_is_deleted", "UInt8", ""},
			},
		}
		inspector := NewSchemaInspector(cli)
		var cfg config.ClickHouseConfig
		cfg.Cluster = "c1"
		cfg.SetDefault()
		cfg.SchemaEvolution.Mode = config.SchemaEvolutionAddColumn

		err := HandleRelationSchemaEvolution(context.Background(), inspector, cli, rel, rule, cfg)
		require.NoError(t, err)
		require.Len(t, cli.execQueries, 1)
		assert.Equal(t, "ALTER TABLE `analytics`.`users` ON CLUSTER `c1` ADD COLUMN IF NOT EXISTS `extra_tag` Nullable(String)", cli.execQueries[0])
	})
}
