// Package spill keeps ClickHouse batches in an external queue while ClickHouse
// is unreachable, and replays them once it is back.
//
// The package defines only the transport contract (Queue). A transport that
// needs a cloud SDK lives in its own Go module, such as spill/sqs, so users of
// this library who do not spill do not pull in that SDK.
//
// Correctness rests on the target tables being ReplacingMergeTree with the
// row version set to the WAL LSN: replay may be unordered and at-least-once.
package spill

import (
	"context"
	"time"

	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
)

// OutMessage is one message to send. Body is an encoded, possibly compressed,
// envelope; it holds row data and must never be logged.
type OutMessage struct {
	// ID identifies the message within one Send call. It must be unique in that call.
	ID   string
	Body []byte
}

// InMessage is one received message. Body is untrusted input: it is decoded
// and validated before anything is written.
type InMessage struct {
	// MessageID is the queue's id for the message. It is safe to log.
	MessageID string
	// ReceiptHandle deletes this delivery of the message.
	ReceiptHandle string
	Body          []byte
	// ReceiveCount is how many times the message has been received, including this time.
	ReceiveCount int
}

// Depth is the approximate number of messages in the queue.
type Depth struct {
	// Visible messages are waiting to be received.
	Visible int64
	// NotVisible messages have been received and not yet deleted.
	NotVisible int64
	// Delayed messages are not yet available to receive.
	Delayed int64
}

// Total returns the sum of all counts.
func (d Depth) Total() int64 {
	return d.Visible + d.NotVisible + d.Delayed
}

// Empty reports whether every count is zero.
func (d Depth) Empty() bool {
	return d.Total() == 0
}

// Queue is the transport that holds spilled batches. Implementations must be
// safe for concurrent use.
type Queue interface {
	// Send sends msgs. It returns nil only if every message was accepted by
	// the queue; on any error the caller treats the whole call as failed and
	// sends again, so a partial success must still return an error.
	Send(ctx context.Context, msgs []OutMessage) error
	// Receive long-polls for up to max messages, waiting at most wait, and
	// hides the received messages from other receivers for visibility.
	Receive(ctx context.Context, max int, wait, visibility time.Duration) ([]InMessage, error)
	// Delete removes a received message. It is called only after the message's
	// rows are written to ClickHouse.
	Delete(ctx context.Context, receiptHandle string) error
	// Depth returns the approximate number of messages in the queue.
	Depth(ctx context.Context) (Depth, error)
}

// Spiller sends a batch to the queue. It returns nil only when every part of
// the batch has been accepted; only then may the batch's WAL positions be
// acknowledged.
type Spiller interface {
	Spill(ctx context.Context, batch *clickhouse.Batch) error
}
