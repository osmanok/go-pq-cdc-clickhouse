package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testQueueURL = "https://sqs.eu-west-1.amazonaws.com/123456789012/cdc-spill"

func validSpillConfig() Config {
	cfg := validBaseConfig()
	cfg.ClickHouse.Spill = SpillConfig{Enabled: true, QueueURL: testQueueURL}
	return cfg
}

func TestSpillConfig_Defaults(t *testing.T) {
	cfg := validSpillConfig()
	cfg.SetDefault()
	require.NoError(t, cfg.Validate())

	s := cfg.ClickHouse.Spill
	assert.Equal(t, 2*time.Minute, s.After)
	assert.Equal(t, 15*time.Second, s.ProbeInterval)
	assert.Equal(t, 256*1024, s.MaxMessageBytes)
	assert.Equal(t, 5*time.Minute, s.VisibilityTimeout)
	assert.Equal(t, 1, s.Drain.Concurrency)
	assert.Equal(t, 20, s.Drain.WaitTimeSeconds)
}

func TestSpillConfig_DisabledSkipsValidation(t *testing.T) {
	cfg := validBaseConfig()
	cfg.ClickHouse.Spill = SpillConfig{QueueURL: "ftp://nope", MaxMessageBytes: 1}
	cfg.SetDefault()
	require.NoError(t, cfg.Validate())
}

func TestSpillConfig_ValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(c *Config)
		wantErr string
	}{
		{"empty queueURL", func(c *Config) { c.ClickHouse.Spill.QueueURL = "" }, "clickhouse.spill.queueURL"},
		{"queueURL not a URL", func(c *Config) { c.ClickHouse.Spill.QueueURL = "://bad" }, "clickhouse.spill.queueURL"},
		{"plain http to a remote host", func(c *Config) {
			c.ClickHouse.Spill.QueueURL = "http://sqs.eu-west-1.amazonaws.com/123456789012/q"
		}, "https"},
		{"other scheme", func(c *Config) { c.ClickHouse.Spill.QueueURL = "file:///etc/passwd" }, "https"},
		{"credentials in the URL", func(c *Config) {
			c.ClickHouse.Spill.QueueURL = "https://user:pass@sqs.eu-west-1.amazonaws.com/123456789012/q"
		}, "credentials"},
		{"no host", func(c *Config) { c.ClickHouse.Spill.QueueURL = "https:///123456789012/q" }, "host"},
		{"negative after", func(c *Config) { c.ClickHouse.Spill.After = -time.Second }, "clickhouse.spill.after"},
		{"negative probeInterval", func(c *Config) { c.ClickHouse.Spill.ProbeInterval = -time.Second }, "clickhouse.spill.probeInterval"},
		{"maxMessageBytes below the SQS minimum", func(c *Config) { c.ClickHouse.Spill.MaxMessageBytes = 1023 }, "clickhouse.spill.maxMessageBytes"},
		{"maxMessageBytes above the SQS maximum", func(c *Config) { c.ClickHouse.Spill.MaxMessageBytes = 1024*1024 + 1 }, "clickhouse.spill.maxMessageBytes"},
		{"visibilityTimeout too short", func(c *Config) { c.ClickHouse.Spill.VisibilityTimeout = 9 * time.Second }, "clickhouse.spill.visibilityTimeout"},
		{"visibilityTimeout above 12h", func(c *Config) { c.ClickHouse.Spill.VisibilityTimeout = 12*time.Hour + time.Second }, "clickhouse.spill.visibilityTimeout"},
		{"visibilityTimeout not whole seconds", func(c *Config) { c.ClickHouse.Spill.VisibilityTimeout = 30*time.Second + time.Millisecond }, "whole seconds"},
		{"negative drain concurrency", func(c *Config) { c.ClickHouse.Spill.Drain.Concurrency = -1 }, "clickhouse.spill.drain.concurrency"},
		{"waitTimeSeconds above 20", func(c *Config) { c.ClickHouse.Spill.Drain.WaitTimeSeconds = 21 }, "clickhouse.spill.drain.waitTimeSeconds"},
		{"drain plus live writers exceed the pool", func(c *Config) {
			c.ClickHouse.MaxOpenConns = 4
			c.ClickHouse.Batch.MaxInFlightBatches = 4
			c.ClickHouse.Spill.Drain.Concurrency = 1
		}, "maxOpenConns"},
		{"global append_only", func(c *Config) { c.ClickHouse.SyncMode = SyncModeAppendOnly }, "append_only"},
		{"append_only table rule", func(c *Config) {
			c.ClickHouse.TableMapping = map[string]TableRuleConfig{
				"public.users":  {Table: "users"},
				"public.events": {Table: "events", SyncMode: SyncModeAppendOnly},
			}
		}, "public.events"},
		{"rule inherits global append_only", func(c *Config) {
			c.ClickHouse.SyncMode = SyncModeAppendOnly
			c.ClickHouse.TableMapping = map[string]TableRuleConfig{
				"public.users":  {Table: "users", SyncMode: SyncModeReplacing},
				"public.events": {Table: "events"},
			}
		}, "public.events"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validSpillConfig()
			tt.mutate(&cfg)
			cfg.SetDefault()
			err := cfg.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestSpillConfig_ValidBoundaries(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(c *Config)
	}{
		{"maxMessageBytes at the SQS minimum", func(c *Config) { c.ClickHouse.Spill.MaxMessageBytes = 1024 }},
		{"maxMessageBytes at the SQS maximum", func(c *Config) { c.ClickHouse.Spill.MaxMessageBytes = 1024 * 1024 }},
		{"visibilityTimeout at 10s", func(c *Config) { c.ClickHouse.Spill.VisibilityTimeout = 10 * time.Second }},
		{"visibilityTimeout at 12h", func(c *Config) { c.ClickHouse.Spill.VisibilityTimeout = 12 * time.Hour }},
		{"waitTimeSeconds at 1", func(c *Config) { c.ClickHouse.Spill.Drain.WaitTimeSeconds = 1 }},
		{"http to localhost", func(c *Config) { c.ClickHouse.Spill.QueueURL = "http://localhost:4566/000000000000/q" }},
		{"http to 127.0.0.1", func(c *Config) { c.ClickHouse.Spill.QueueURL = "http://127.0.0.1:4566/000000000000/q" }},
		{"pool exactly fits", func(c *Config) {
			c.ClickHouse.MaxOpenConns = 5
			c.ClickHouse.Batch.MaxInFlightBatches = 4
			c.ClickHouse.Spill.Drain.Concurrency = 1
		}},
		{"every rule overrides a global append_only", func(c *Config) {
			c.ClickHouse.SyncMode = SyncModeAppendOnly
			c.ClickHouse.TableMapping = map[string]TableRuleConfig{"public.users": {Table: "users", SyncMode: SyncModeReplacing}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validSpillConfig()
			tt.mutate(&cfg)
			cfg.SetDefault()
			require.NoError(t, cfg.Validate())
		})
	}
}

func TestSpillConfig_AllowedTargets(t *testing.T) {
	t.Run("empty tableMapping allows only the default database", func(t *testing.T) {
		cfg := validSpillConfig()
		cfg.SetDefault()
		allowed := cfg.ClickHouse.SpillTargetAllowed
		assert.True(t, allowed("analytics", "users"))
		assert.False(t, allowed("other_db", "users"))
		assert.False(t, allowed("", "users"))
		assert.False(t, allowed("analytics", ""))
	})

	t.Run("tableMapping allows only resolved rule targets", func(t *testing.T) {
		cfg := validSpillConfig()
		cfg.ClickHouse.TableMapping = map[string]TableRuleConfig{
			"public.users":  {Table: "users_v2"},
			"billing.items": {Database: "billing", Table: "items"},
		}
		cfg.SetDefault()
		allowed := cfg.ClickHouse.SpillTargetAllowed
		assert.True(t, allowed("analytics", "users_v2"))
		assert.True(t, allowed("billing", "items"))
		assert.False(t, allowed("analytics", "users"))
		assert.False(t, allowed("analytics", "items"))
		assert.False(t, allowed("system", "users"))
	})
}
