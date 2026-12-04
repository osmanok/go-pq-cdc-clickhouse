// Package spill keeps ClickHouse batches in an SQS queue while ClickHouse is
// unreachable and replays them once it is back. Correctness rests on the
// target tables being ReplacingMergeTree with the row version set to the WAL
// LSN: replay may be unordered and at-least-once.
//
// The package holds only the Queue contract; the SQS implementation is the
// separate spill/sqs module, so the library does not depend on the AWS SDK.
package spill

import (
	"context"
	"fmt"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
)

// OutMessage is a message to send. Body holds row data: never log it.
type OutMessage struct {
	ID   string // unique within one Send call
	Body []byte
}

// InMessage is a received message. Body is untrusted.
type InMessage struct {
	MessageID     string // safe to log
	ReceiptHandle string
	Body          []byte
}

// Depth is the approximate number of messages in the queue.
type Depth struct {
	Visible, NotVisible, Delayed int64
}

// Total returns the sum of all counts.
func (d Depth) Total() int64 { return d.Visible + d.NotVisible + d.Delayed }

// Empty reports whether every count is zero.
func (d Depth) Empty() bool { return d.Total() == 0 }

// Queue is the transport for spilled batches. It must be safe for concurrent use.
type Queue interface {
	// Send returns nil only if every message was accepted.
	Send(ctx context.Context, msgs []OutMessage) error
	// Receive long-polls for up to max messages and hides them for visibility.
	Receive(ctx context.Context, max int, wait, visibility time.Duration) ([]InMessage, error)
	Delete(ctx context.Context, receiptHandle string) error
	Depth(ctx context.Context) (Depth, error)
}

// Spiller sends batches to the queue while the circuit is open. It
// implements batch.Spiller.
type Spiller struct {
	codec   *Codec
	queue   Queue
	breaker *Breaker
	metrics *metric.Metrics
	log     logger.Logger
}

// NewSpiller creates a Spiller. metrics and log may be nil.
func NewSpiller(codec *Codec, queue Queue, breaker *Breaker, m *metric.Metrics, log logger.Logger) *Spiller {
	return &Spiller{codec: codec, queue: queue, breaker: breaker, metrics: m, log: log}
}

// Active reports whether the circuit is open.
func (s *Spiller) Active() bool { return s.breaker.IsOpen() }

// Spill sends every chunk of batch. It returns nil only when all of them were
// accepted, and an error wrapping ErrNotSpillable when the batch cannot be
// spilled unchanged.
func (s *Spiller) Spill(ctx context.Context, batch *clickhouse.Batch) error {
	msgs, err := s.codec.Encode(batch)
	if err != nil {
		s.metrics.IncSpillError("not_spillable")
		return err
	}
	if err := s.queue.Send(ctx, msgs); err != nil {
		s.metrics.IncSpillError("send")
		return fmt.Errorf("spill: send %d messages: %w", len(msgs), err)
	}
	s.metrics.AddSpilledRows(batch.Database, batch.Table, len(batch.Actions))
	if s.log != nil {
		s.log.Info("spilled batch", "database", batch.Database, "table", batch.Table, "rows", len(batch.Actions),
			"firstLSN", batch.FirstLSN.String(), "lastLSN", batch.LastLSN.String(), "messages", len(msgs))
	}
	return nil
}
