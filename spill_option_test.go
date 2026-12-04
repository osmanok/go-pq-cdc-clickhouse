package clickhousecdc

import (
	"context"
	"testing"
	"time"

	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nopQueue struct{}

func (nopQueue) Send(context.Context, []spill.OutMessage) error { return nil }
func (nopQueue) Receive(context.Context, int, time.Duration, time.Duration) ([]spill.InMessage, error) {
	return nil, nil
}
func (nopQueue) Delete(context.Context, string) error       { return nil }
func (nopQueue) Depth(context.Context) (spill.Depth, error) { return spill.Depth{}, nil }

var _ spill.Queue = nopQueue{}

func spillTestConfig(enabled bool) config.Config {
	return config.Config{
		CDC: cdcConfig.Config{
			Host:     "127.0.0.1",
			Port:     5432,
			Username: "cdc",
			Password: "test-only",
			Database: "app",
			Publication: publication.Config{
				Name: "pub",
				Tables: publication.Tables{
					{Name: "users", Schema: "public", ReplicaIdentity: publication.ReplicaIdentityFull},
				},
			},
			Slot: slot.Config{Name: "slot_1"},
		},
		ClickHouse: config.ClickHouseConfig{
			// Unroutable on purpose: these tests must fail before any connection attempt.
			Addresses: []string{"192.0.2.1:9000"},
			Database:  "analytics",
			Spill: config.SpillConfig{
				Enabled:  enabled,
				Type:     config.SpillTypeSQS,
				QueueURL: "https://sqs.eu-west-1.amazonaws.com/123456789012/cdc-spill",
			},
		},
	}
}

func TestWithSpillQueue_SetsOption(t *testing.T) {
	var o options
	WithSpillQueue(nopQueue{})(&o)
	assert.NotNil(t, o.spillQueue)
}

func TestNewConnector_SpillEnabledWithoutQueueFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := NewConnector(ctx, spillTestConfig(true), nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSpillQueueRequired)
	assert.Contains(t, err.Error(), "WithSpillQueue")
	assert.Contains(t, err.Error(), "library-only")
}

func TestNewConnector_SpillQueueWithoutEnabledFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := NewConnector(ctx, spillTestConfig(false), nil, WithSpillQueue(nopQueue{}))
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSpillNotEnabled)
}

func TestNewConnector_InvalidSpillConfigFailsValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cfg := spillTestConfig(true)
	cfg.ClickHouse.Spill.QueueURL = "http://attacker.example.com/q"
	_, err := NewConnector(ctx, cfg, nil, WithSpillQueue(nopQueue{}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "config validation")
	assert.Contains(t, err.Error(), "clickhouse.spill.queueURL")
}
