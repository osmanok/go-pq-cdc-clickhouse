package cdc

import (
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testCHConfig() config.ClickHouseConfig {
	cfg := config.ClickHouseConfig{
		Addresses: []string{"127.0.0.1:9000"},
		Database:  "analytics",
	}
	cfg.SetDefault()
	return cfg
}

func TestDefaultMapper_ReplacingLifecycleAndPKUpdateSplit(t *testing.T) {
	cfg := testCHConfig()
	cfg.TableMapping = map[string]config.TableRuleConfig{
		"public.users": {
			Table:          "users",
			ColumnMapping:  map[string]string{"full_name": "name"},
			ExcludeColumns: []string{"secret"},
		},
	}
	mapper := DefaultMapper(&cfg, logger.NewSlog(0))

	rel := &format.Relation{
		OID:       100,
		Namespace: "public",
		Name:      "users",
		Columns: []tuple.RelationColumn{
			{Name: "id", Flags: 1},
			{Name: "full_name", Flags: 0},
			{Name: "secret", Flags: 0},
		},
	}

	// Snapshot gets _version = 0
	actions, err := mapper(&Message{
		Operation: OperationSnapshot,
		Schema:    "public",
		Table:     "users",
		NewData:   map[string]any{"id": int64(1), "full_name": "Alice", "secret": "s"},
	})
	require.NoError(t, err)
	require.Len(t, actions, 1)
	assert.Equal(t, uint64(0), actions[0].Version)
	assert.False(t, actions[0].IsDelete)
	assert.Equal(t, map[string]any{"id": int64(1), "name": "Alice"}, actions[0].Values)

	// Unmapped table returns empty slice
	actions, err = mapper(&Message{
		Operation: OperationInsert,
		Schema:    "public",
		Table:     "other_table",
		LSN:       pq.LSN(100),
		NewData:   map[string]any{"id": int64(1)},
	})
	require.NoError(t, err)
	assert.Empty(t, actions)

	// PK update splits into a tombstone at LSN-1 and an upsert at LSN, so the
	// upsert wins whatever order the two are written in.
	actions, err = mapper(&Message{
		Operation: OperationUpdate,
		Schema:    "public",
		Table:     "users",
		LSN:       pq.LSN(555),
		Relation:  rel,
		OldData:   map[string]any{"id": int64(1), "full_name": "Alice"},
		NewData:   map[string]any{"id": int64(2), "full_name": "Alice"},
	})
	require.NoError(t, err)
	require.Len(t, actions, 2)
	assert.True(t, actions[0].IsDelete)
	assert.True(t, actions[0].IsDelete)
	assert.Equal(t, uint64(554), actions[0].Version)
	assert.Equal(t, int64(1), actions[0].Values["id"])

	assert.False(t, actions[1].IsDelete)
	assert.Equal(t, uint64(555), actions[1].Version)
	assert.Equal(t, int64(2), actions[1].Values["id"])

	// Delete uses OldData
	actions, err = mapper(&Message{
		Operation: OperationDelete,
		Schema:    "public",
		Table:     "users",
		LSN:       pq.LSN(777),
		OldData:   map[string]any{"id": int64(2)},
	})
	require.NoError(t, err)
	require.Len(t, actions, 1)
	assert.True(t, actions[0].IsDelete)
	assert.True(t, actions[0].IsDelete)
	assert.Equal(t, uint64(777), actions[0].Version)
	assert.Equal(t, map[string]any{"id": int64(2)}, actions[0].Values)
}

func TestDefaultMapper_ToastPolicies(t *testing.T) {
	t.Run("error policy fails on unchanged toast", func(t *testing.T) {
		cfg := testCHConfig()
		mapper := DefaultMapper(&cfg, nil)

		_, err := mapper(&Message{
			Operation:             OperationUpdate,
			Schema:                "public",
			Table:                 "docs",
			LSN:                   pq.LSN(10),
			NewData:               map[string]any{"id": int64(1)},
			UnchangedToastColumns: []string{"body"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "REPLICA IDENTITY FULL")
	})

	t.Run("excluded toast column does not trigger error", func(t *testing.T) {
		cfg := testCHConfig()
		cfg.TableMapping = map[string]config.TableRuleConfig{
			"public.docs": {
				Table:          "docs",
				ExcludeColumns: []string{"body"},
			},
		}
		mapper := DefaultMapper(&cfg, nil)

		actions, err := mapper(&Message{
			Operation:             OperationUpdate,
			Schema:                "public",
			Table:                 "docs",
			LSN:                   pq.LSN(10),
			NewData:               map[string]any{"id": int64(1), "body": nil},
			UnchangedToastColumns: []string{"body"},
		})
		require.NoError(t, err)
		require.Len(t, actions, 1)
	})

	t.Run("warn_and_skip skips row cleanly", func(t *testing.T) {
		cfg := testCHConfig()
		cfg.ToastPolicy = config.ToastPolicyWarnAndSkip
		mapper := DefaultMapper(&cfg, logger.NewSlog(0))

		actions, err := mapper(&Message{
			Operation:             OperationUpdate,
			Schema:                "public",
			Table:                 "docs",
			LSN:                   pq.LSN(10),
			NewData:               map[string]any{"id": int64(1)},
			UnchangedToastColumns: []string{"body"},
		})
		require.NoError(t, err)
		assert.Empty(t, actions)
	})
}

func TestDefaultMapper_AppendOnlyAndTruncate(t *testing.T) {
	cfg := testCHConfig()
	cfg.TableMapping = map[string]config.TableRuleConfig{
		"public.orders": {
			Table:          "orders_changelog",
			SyncMode:       config.SyncModeAppendOnly,
			TruncatePolicy: config.TruncatePolicyTruncateTable,
		},
	}
	mapper := DefaultMapper(&cfg, nil)

	evTime := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	actions, err := mapper(&Message{
		Operation: OperationInsert,
		Schema:    "public",
		Table:     "orders",
		EventTime: evTime,
		LSN:       pq.LSN(100),
		CommitLSN: pq.LSN(120),
		XID:       42,
		NewData:   map[string]any{"id": int64(9)},
	})
	require.NoError(t, err)
	require.Len(t, actions, 1)
	assert.False(t, actions[0].IsDelete)
	assert.Equal(t, "c", actions[0].Values["_op"])
	assert.Equal(t, uint64(100), actions[0].Values["_lsn"])
	assert.Equal(t, uint64(120), actions[0].Values["_commit_lsn"])
	assert.Equal(t, uint32(42), actions[0].Values["_xid"])
	assert.Equal(t, evTime, actions[0].Values["_event_time"])

	// Truncate
	actions, err = mapper(&Message{
		Operation: OperationTruncate,
		TruncateRelations: []*format.Relation{
			{Namespace: "public", Name: "orders"},
		},
	})
	require.NoError(t, err)
	require.Len(t, actions, 1)
	assert.Equal(t, clickhouse.ActionTruncate, actions[0].Type)
	assert.Equal(t, "analytics", actions[0].Database)
	assert.Equal(t, "orders_changelog", actions[0].Table)
}

// A primary-key change is split into a tombstone and an upsert. Replayed
// from the spill queue in any order, the upsert must still win: the
// tombstone's version must be lower.
func TestDefaultMapper_PKSplitIsOrderIndependent(t *testing.T) {
	cfg := testCHConfig()
	cfg.TableMapping = map[string]config.TableRuleConfig{"public.users": {Table: "users"}}
	mapper := DefaultMapper(&cfg, logger.NewSlog(0))

	rel := &format.Relation{OID: 100, Namespace: "public", Name: "users", ReplicaID: 'f',
		Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}, {Name: "name", Flags: 1}}}
	actions, err := mapper(&Message{
		Operation: OperationUpdate, Schema: "public", Table: "users", LSN: pq.LSN(9000), Relation: rel, PrimaryKey: []string{"id"},
		OldData: map[string]any{"id": int64(9), "name": "old"},
		NewData: map[string]any{"id": int64(10), "name": "new"},
	})
	require.NoError(t, err)
	require.Len(t, actions, 2)
	tombstone, upsert := actions[0], actions[1]
	require.True(t, tombstone.IsDelete)
	require.False(t, upsert.IsDelete)
	assert.Equal(t, uint64(9000), upsert.Version, "_version stays the event LSN")
	assert.Less(t, tombstone.Version, upsert.Version)
	assert.Greater(t, tombstone.Version, uint64(0))
}

// Under REPLICA IDENTITY FULL the relation flags every column as a key, so
// they cannot tell a primary-key change from any other UPDATE. The real key
// (Message.PrimaryKey, looked up from pg_index) decides instead.
func TestDefaultMapper_ReplicaIdentityFullUsesTheRealPrimaryKey(t *testing.T) {
	cfg := testCHConfig()
	cfg.TableMapping = map[string]config.TableRuleConfig{"public.users": {Table: "users"}}
	mapper := DefaultMapper(&cfg, logger.NewSlog(0))
	rel := &format.Relation{OID: 100, Namespace: "public", Name: "users", ReplicaID: 'f',
		Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}, {Name: "status", Flags: 1}}}
	update := func(pk []string, oldID, newID int64) []clickhouse.Action {
		t.Helper()
		actions, err := mapper(&Message{
			Operation: OperationUpdate, Schema: "public", Table: "users", LSN: pq.LSN(9000), Relation: rel, PrimaryKey: pk,
			OldData: map[string]any{"id": oldID, "status": "draft"},
			NewData: map[string]any{"id": newID, "status": "paid"},
		})
		require.NoError(t, err)
		return actions
	}

	t.Run("non-key change is one upsert", func(t *testing.T) {
		actions := update([]string{"id"}, 9, 9)
		require.Len(t, actions, 1)
		assert.False(t, actions[0].IsDelete)
		assert.Equal(t, uint64(9000), actions[0].Version)
	})
	t.Run("key change is a tombstone and an upsert", func(t *testing.T) {
		actions := update([]string{"id"}, 9, 10)
		require.Len(t, actions, 2)
		assert.Equal(t, int64(9), actions[0].Values["id"])
		assert.True(t, actions[0].IsDelete)
		assert.Equal(t, int64(10), actions[1].Values["id"])
	})
	t.Run("unknown key under FULL does not split", func(t *testing.T) {
		require.Len(t, update(nil, 9, 9), 1)
	})
	t.Run("configured primaryKey wins", func(t *testing.T) {
		cfg.TableMapping["public.users"] = config.TableRuleConfig{Table: "users", PrimaryKey: []string{"status"}}
		defer func() { cfg.TableMapping["public.users"] = config.TableRuleConfig{Table: "users"} }()
		require.Len(t, update([]string{"id"}, 9, 9), 2, "status is the configured key and it changed")
	})
}
