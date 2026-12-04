package main

import (
	"testing"

	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckCLISupport(t *testing.T) {
	t.Run("spill disabled is supported", func(t *testing.T) {
		require.NoError(t, checkCLISupport(config.Config{}))
	})

	t.Run("spill enabled is rejected as library-only", func(t *testing.T) {
		cfg := config.Config{}
		cfg.ClickHouse.Spill.Enabled = true

		err := checkCLISupport(cfg)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "clickhouse.spill.enabled")
		assert.Contains(t, err.Error(), "library-only")
		assert.Contains(t, err.Error(), "WithSpillQueue")
	})
}
