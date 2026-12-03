package config

import (
	"encoding/json"
	"errors"
	"fmt"

	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
)

// Config holds the root configuration for both the PostgreSQL CDC source
// and the ClickHouse sink.
type Config struct {
	CDC        cdcConfig.Config `json:"cdc" yaml:"cdc"`
	ClickHouse ClickHouseConfig `json:"clickhouse" yaml:"clickhouse"`
}

// SetDefault applies default values across both CDC and ClickHouse settings.
func (c *Config) SetDefault() {
	c.CDC.SetDefault()
	c.ClickHouse.SetDefault()
}

// Validate checks both CDC and ClickHouse configurations for errors.
func (c *Config) Validate() error {
	var heartbeatErr error
	if c.CDC.IsHeartbeatEnabled() {
		// go-pq-cdc acks heartbeat rows itself, before they reach the listener,
		// and that ack confirms the WAL position past rows still buffered here.
		// A crash would then lose those rows.
		heartbeatErr = errors.New("cdc.heartbeat is not supported: go-pq-cdc acknowledges heartbeat rows past rows still buffered for ClickHouse; idle slots already advance on keepalives")
	}
	return errors.Join(
		heartbeatErr,
		c.CDC.Validate(),
		c.ClickHouse.Validate(),
	)
}

// Print logs the effective configuration as JSON with sensitive credentials redacted.
func (c *Config) Print() {
	cfg := *c
	cfg.CDC.Password = "*******"
	cfg.ClickHouse.Password = "*******"
	b, _ := json.Marshal(cfg)
	fmt.Println("used config: " + string(b))
}
