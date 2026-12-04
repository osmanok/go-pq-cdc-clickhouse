package clickhousecdc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	cdcConfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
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

// A TRUNCATE is not versioned: rows replayed from the queue after it would
// reappear. While spilling it stops the connector instead.
func TestConnectorListener_TruncateWhileSpillingIsFatal(t *testing.T) {
	tests := []struct {
		name      string
		idle      func(context.Context) (bool, error)
		wantFatal bool
	}{
		{"circuit open or queue not empty", func(context.Context) (bool, error) { return false, nil }, true},
		{"queue state unknown", func(context.Context) (bool, error) { return false, errors.New("access denied") }, true},
		{"idle", func(context.Context) (bool, error) { return true, nil }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, fw := newTestConnector(t, config.ClickHouseConfig{TruncatePolicy: config.TruncatePolicyTruncateTable})
			c.spillIdle = tt.idle

			rel := &format.Relation{OID: 10, Namespace: "public", Name: "users", Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}}}
			c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: func() error { return nil }})
			var acked atomic.Bool
			c.listener(&replication.ListenerContext{
				Context: context.Background(),
				Message: &format.Truncate{Relations: []*format.Relation{rel}},
				Ack:     func() error { acked.Store(true); return nil },
			})

			if tt.wantFatal {
				require.True(t, c.hasFatal.Load())
				assert.ErrorIs(t, c.getFatalError(), ErrTruncateWhileSpilling)
				assert.Empty(t, fw.truncates, "the table is not truncated")
				assert.False(t, acked.Load(), "the TRUNCATE is not acknowledged")
				return
			}
			assert.False(t, c.hasFatal.Load())
			assert.Equal(t, [][2]string{{"analytics", "users"}}, fw.truncates)
			assert.True(t, acked.Load())
		})
	}
}

// A circuit that opens while the TRUNCATE itself retries is the same case.
func TestConnectorListener_TruncateCutShortByTheCircuitIsFatal(t *testing.T) {
	c, fw := newTestConnector(t, config.ClickHouseConfig{TruncatePolicy: config.TruncatePolicyTruncateTable})
	c.spillIdle = func(context.Context) (bool, error) { return true, nil }
	fw.truncateErr = map[string]error{"analytics.users": fmt.Errorf("%w: %w", writer.ErrCircuitOpen, io.EOF)}

	rel := &format.Relation{OID: 10, Namespace: "public", Name: "users", Columns: []tuple.RelationColumn{{Name: "id", Flags: 1}}}
	c.listener(&replication.ListenerContext{Context: context.Background(), Message: rel, Ack: func() error { return nil }})
	c.listener(&replication.ListenerContext{
		Context: context.Background(),
		Message: &format.Truncate{Relations: []*format.Relation{rel}},
		Ack:     func() error { return nil },
	})
	require.True(t, c.hasFatal.Load())
	assert.ErrorIs(t, c.getFatalError(), ErrTruncateWhileSpilling)
}
