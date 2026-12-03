package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validBaseConfig() Config {
	return Config{
		CDC: cdcConfig.Config{
			Host:     "127.0.0.1",
			Port:     5432,
			Username: "cdc",
			Password: "secret",
			Database: "app",
			Publication: publication.Config{
				Name: "pub",
				Tables: publication.Tables{
					{Name: "users", Schema: "public", ReplicaIdentity: publication.ReplicaIdentityFull},
				},
			},
			Slot: slot.Config{
				Name: "slot_1",
			},
		},
		ClickHouse: ClickHouseConfig{
			Addresses: []string{"127.0.0.1:9000"},
			Database:  "analytics",
			Username:  "default",
		},
	}
}

func TestConfig_DefaultsAndValidation(t *testing.T) {
	cfg := validBaseConfig()
	cfg.SetDefault()

	require.NoError(t, cfg.Validate())
	assert.Equal(t, ProtocolNative, cfg.ClickHouse.Protocol)
	assert.Equal(t, CompressionLZ4, cfg.ClickHouse.Compression)
	assert.Equal(t, 10*time.Second, cfg.ClickHouse.DialTimeout)
	assert.Equal(t, 60*time.Second, cfg.ClickHouse.ReadTimeout)
	assert.Equal(t, 10, cfg.ClickHouse.MaxOpenConns)
	assert.Equal(t, 5, cfg.ClickHouse.MaxIdleConns)
	assert.Equal(t, time.Hour, cfg.ClickHouse.ConnMaxLifetime)
	assert.True(t, cfg.ClickHouse.DedupTokenEnabled())
	assert.Equal(t, SyncModeReplacing, cfg.ClickHouse.SyncMode)
	assert.Equal(t, ToastPolicyError, cfg.ClickHouse.ToastPolicy)
	assert.Equal(t, TruncatePolicyIgnore, cfg.ClickHouse.TruncatePolicy)
	assert.Equal(t, NullPolicyDefault, cfg.ClickHouse.NullPolicy)
	assert.Equal(t, 50000, cfg.ClickHouse.Batch.SizeLimit)
	assert.Equal(t, 100000, cfg.ClickHouse.Batch.SnapshotSizeLimit)
	assert.Equal(t, int64(32*1024*1024), cfg.ClickHouse.Batch.ByteSizeLimitBytes())
	assert.Equal(t, int64(256*1024*1024), cfg.ClickHouse.Batch.MaxBufferedBytesValue())
	assert.Equal(t, 2*time.Second, cfg.ClickHouse.Batch.TickerDuration)
	assert.Equal(t, 4, cfg.ClickHouse.Batch.MaxInFlightBatches)
	assert.Equal(t, "_version", cfg.ClickHouse.MetadataColumns.Version)
	assert.Equal(t, "_is_deleted", cfg.ClickHouse.MetadataColumns.IsDeleted)
}

func TestClickHouseConfig_DedupTokenExplicitFalse(t *testing.T) {
	cfg := validBaseConfig()
	disabled := false
	cfg.ClickHouse.DedupToken = &disabled
	cfg.SetDefault()

	require.NoError(t, cfg.Validate())
	assert.False(t, cfg.ClickHouse.DedupTokenEnabled())
}

func TestClickHouseConfig_AppendOnlyDefaultsToastAllow(t *testing.T) {
	cfg := validBaseConfig()
	cfg.ClickHouse.SyncMode = SyncModeAppendOnly
	cfg.SetDefault()

	require.NoError(t, cfg.Validate())
	assert.Equal(t, ToastPolicyAllow, cfg.ClickHouse.ToastPolicy)
}

func TestClickHouseConfig_ValidationErrors(t *testing.T) {
	t.Run("missing addresses and database", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.Addresses = nil
		cfg.ClickHouse.Database = ""
		cfg.SetDefault()

		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "clickhouse.addresses")
		assert.Contains(t, err.Error(), "clickhouse.database")
	})

	t.Run("async_insert without wait_for_async_insert", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.Settings = map[string]any{"async_insert": 1}
		cfg.SetDefault()

		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "wait_for_async_insert")
	})

	t.Run("async_insert with wait_for_async_insert=1 is valid", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.Settings = map[string]any{"async_insert": 1, "wait_for_async_insert": 1}
		cfg.SetDefault()

		require.NoError(t, cfg.Validate())
	})

	t.Run("maxBufferedBytes smaller than byteSizeLimit", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.Batch.ByteSizeLimit = "64mb"
		cfg.ClickHouse.Batch.MaxBufferedBytes = "32mb"
		cfg.SetDefault()

		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "maxBufferedBytes")
	})

	t.Run("onPermanentError=dlq requires dlq.enabled", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.Retry.OnPermanentError = PermanentErrorDLQ
		cfg.SetDefault()

		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "clickhouse.dlq.enabled")

		cfg.ClickHouse.DLQ.Enabled = true
		cfg.ClickHouse.DLQ.Table = "cdc_dlq"
		cfg.SetDefault()
		require.NoError(t, cfg.Validate())
		assert.Equal(t, "analytics", cfg.ClickHouse.DLQ.Database)
	})
}

func TestDLQRetentionDefaults(t *testing.T) {
	cfg := validBaseConfig()
	cfg.ClickHouse.DLQ = DLQConfig{Enabled: true, Table: "cdc_dlq"}
	cfg.SetDefault()
	assert.Equal(t, DefaultDLQRetentionDays, cfg.ClickHouse.DLQ.RetentionDays)
	assert.Equal(t, 30, DefaultDLQRetentionDays)

	cfg.ClickHouse.DLQ.RetentionDays = -1
	cfg.SetDefault()
	assert.Equal(t, -1, cfg.ClickHouse.DLQ.RetentionDays, "-1 disables the TTL and must survive SetDefault")
	require.NoError(t, cfg.Validate())

	cfg.ClickHouse.DLQ.RetentionDays = -5
	require.ErrorContains(t, cfg.Validate(), "clickhouse.dlq.retentionDays")
}

func TestParseByteSize(t *testing.T) {
	tests := []struct {
		input   string
		want    int64
		wantErr bool
	}{
		{"1024", 1024, false},
		{"512b", 512, false},
		{"10kb", 10 * 1024, false},
		{"32MB", 32 * 1024 * 1024, false},
		{"2GiB", 2 * 1024 * 1024 * 1024, false},
		{"", 0, true},
		{"mb", 0, true},
		{"10tb", 0, true},
	}

	for _, tc := range tests {
		got, err := ParseByteSize(tc.input)
		if tc.wantErr {
			require.Error(t, err, tc.input)
		} else {
			require.NoError(t, err, tc.input)
			assert.Equal(t, tc.want, got, tc.input)
		}
	}
}

func TestResolveTableRule(t *testing.T) {
	t.Run("empty mapping maps 1:1", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.SetDefault()

		rule, ok := cfg.ClickHouse.ResolveTableRule("public", "orders")
		require.True(t, ok)
		assert.Equal(t, "analytics", rule.Database)
		assert.Equal(t, "orders", rule.Table)
		assert.Equal(t, SyncModeReplacing, rule.SyncMode)
		assert.Equal(t, ToastPolicyError, rule.ToastPolicy)
	})

	t.Run("explicit mapping filters unmapped tables and applies overrides", func(t *testing.T) {
		cfg := validBaseConfig()
		cfg.ClickHouse.TableMapping = map[string]TableRuleConfig{
			"public.orders": {
				Database:       "events",
				Table:          "orders_changelog",
				SyncMode:       SyncModeAppendOnly,
				ExcludeColumns: []string{"secret"},
				ColumnMapping:  map[string]string{"id": "order_id"},
			},
		}
		cfg.SetDefault()

		_, ok := cfg.ClickHouse.ResolveTableRule("public", "other")
		assert.False(t, ok)

		rule, ok := cfg.ClickHouse.ResolveTableRule("public", "orders")
		require.True(t, ok)
		assert.Equal(t, "events", rule.Database)
		assert.Equal(t, "orders_changelog", rule.Table)
		assert.Equal(t, SyncModeAppendOnly, rule.SyncMode)
		assert.Equal(t, ToastPolicyAllow, rule.ToastPolicy)
		assert.Contains(t, rule.ExcludeColumns, "secret")
		assert.Equal(t, "order_id", rule.ColumnMapping["id"])
	})
}

func TestReadConfigFile_YAMLAndEnvExpansion(t *testing.T) {
	t.Setenv("TEST_PG_PASS", "pg_secret")
	t.Setenv("TEST_CH_PASS", "ch_secret")

	yamlContent := `
cdc:
  host: 127.0.0.1
  port: 5432
  username: postgres
  password: "${TEST_PG_PASS}"
  database: app_db
  publication:
    name: my_pub
    tables:
      - schema: public
        name: users
        replicaIdentity: FULL
  slot:
    name: my_slot
  logger:
    level: INFO
clickhouse:
  addresses:
    - 127.0.0.1:9000
  database: analytics
  username: default
  password: "${TEST_CH_PASS}"
  dedupToken: false
  batch:
    sizeLimit: 1000
    tickerDuration: 1s
`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(yamlContent), 0o600))

	cfg, err := ReadConfigFile(path)
	require.NoError(t, err)
	cfg.SetDefault()
	require.NoError(t, cfg.Validate())

	assert.Equal(t, "pg_secret", cfg.CDC.Password)
	assert.Equal(t, "ch_secret", cfg.ClickHouse.Password)
	assert.False(t, cfg.ClickHouse.DedupTokenEnabled())
	assert.Equal(t, 1000, cfg.ClickHouse.Batch.SizeLimit)
	assert.Equal(t, time.Second, cfg.ClickHouse.Batch.TickerDuration)
}

// go-pq-cdc acks heartbeat rows itself, which confirms the WAL position past
// rows this connector still buffers. A crash would then lose them, so the
// heartbeat option must be refused.
func TestValidateRejectsCDCHeartbeat(t *testing.T) {
	cfg := validBaseConfig()
	cfg.SetDefault()
	require.NoError(t, cfg.Validate())

	cfg.CDC.Heartbeat.Table = publication.Table{Name: "cdc_heartbeat", Schema: "public"}
	cfg.SetDefault()
	require.ErrorContains(t, cfg.Validate(), "cdc.heartbeat")
}
