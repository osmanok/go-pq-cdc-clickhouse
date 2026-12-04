package spill

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
)

// maxReceive is the SQS limit on messages per receive.
const maxReceive = 10

// DrainerConfig configures a Drainer. Metrics and Log may be nil.
type DrainerConfig struct {
	Codec       *Codec
	Queue       Queue
	Writer      writer.Writer
	Breaker     *Breaker
	Metrics     *metric.Metrics
	Log         logger.Logger
	Concurrency int
	Wait        time.Duration // long-poll wait
	Visibility  time.Duration
}

// Drainer replays spilled messages into ClickHouse while the circuit is
// closed. A message is deleted only after its rows are written. One that
// cannot be decoded or written is left alone: it reappears after the
// visibility timeout, and the queue's redrive policy moves it to the DLQ
// after maxReceiveCount receives.
type Drainer struct {
	cfg        DrainerConfig
	inFlight   atomic.Int64
	idle       time.Duration // pause while the circuit is open or after an error
	depthEvery time.Duration
	// After a retryable write failure the drainer stops receiving until the
	// breaker counts a success beyond pausedAt: every receive counts toward
	// maxReceiveCount, and an outage must not push healthy messages to the DLQ.
	paused   atomic.Bool
	pausedAt atomic.Uint64
}

// blocked reports whether the drainer must not receive now.
func (d *Drainer) blocked() bool {
	if d.cfg.Breaker.IsOpen() {
		return true
	}
	if d.paused.Load() && d.cfg.Breaker.Successes() <= d.pausedAt.Load() {
		return true
	}
	d.paused.Store(false)
	return false
}

// NewDrainer creates a Drainer.
func NewDrainer(cfg DrainerConfig) *Drainer {
	return &Drainer{cfg: cfg, idle: time.Second, depthEvery: 30 * time.Second}
}

// Run drains until ctx is done.
func (d *Drainer) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range max(d.cfg.Concurrency, 1) {
		wg.Go(func() { d.work(ctx) })
	}
	wg.Go(func() { d.pollDepth(ctx) })
	wg.Wait()
}

// Idle reports whether the circuit is closed and the queue holds no message,
// visible, in flight or delayed. The counts are approximate.
func (d *Drainer) Idle(ctx context.Context) (bool, error) {
	if d.cfg.Breaker.IsOpen() || d.inFlight.Load() > 0 {
		return false, nil
	}
	depth, err := d.cfg.Queue.Depth(ctx)
	if err != nil {
		return false, fmt.Errorf("spill: read queue depth: %w", err)
	}
	return depth.Empty(), nil
}

func (d *Drainer) pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(d.idle):
	}
}

func (d *Drainer) work(ctx context.Context) {
	for ctx.Err() == nil {
		if d.blocked() {
			d.pause(ctx)
			continue
		}
		msgs, err := d.cfg.Queue.Receive(ctx, maxReceive, d.cfg.Wait, d.cfg.Visibility)
		if err != nil {
			if ctx.Err() == nil {
				d.cfg.Metrics.IncSpillError("receive")
				d.warn("spill queue receive failed", "error", err)
				d.pause(ctx)
			}
			continue
		}
		for _, m := range msgs {
			if d.blocked() {
				break // the rest come back after the visibility timeout
			}
			d.handle(ctx, m)
		}
	}
}

func (d *Drainer) handle(ctx context.Context, m InMessage) {
	d.inFlight.Add(1)
	defer d.inFlight.Add(-1)

	dec, err := d.cfg.Codec.Decode(m.Body)
	if err != nil {
		// The error never contains row data.
		d.cfg.Metrics.IncSpillError("decode")
		d.warn("spill message cannot be decoded; left for the DLQ redrive", "messageId", m.MessageID, "error", err)
		return
	}
	b := dec.Batch
	// Finish before the message becomes visible to another receive.
	wctx, cancel := context.WithTimeout(ctx, d.cfg.Visibility*4/5)
	_, err = d.cfg.Writer.WriteBatch(wctx, b)
	cancel()
	if err != nil {
		if errors.Is(err, writer.ErrCircuitOpen) || writer.IsRetryable(ctx, err) {
			d.pausedAt.Store(d.cfg.Breaker.Successes())
			d.paused.Store(true)
		}
		// Only the error code: ClickHouse error texts can quote values.
		d.cfg.Metrics.IncSpillError("drain_write")
		d.warn("spill message write failed; it will be received again", "messageId", m.MessageID,
			"database", b.Database, "table", b.Table, "rows", len(b.Actions),
			"firstLSN", b.FirstLSN.String(), "lastLSN", b.LastLSN.String(), "errorCode", writer.ErrorCodeString(err))
		return
	}
	if err := d.cfg.Queue.Delete(ctx, m.ReceiptHandle); err != nil {
		// Written but not deleted: the replay is idempotent.
		d.cfg.Metrics.IncSpillError("delete")
		d.warn("spill message delete failed", "messageId", m.MessageID, "error", err)
		return
	}
	d.cfg.Metrics.AddDrainedRows(b.Database, b.Table, len(b.Actions))
}

func (d *Drainer) pollDepth(ctx context.Context) {
	ticker := time.NewTicker(d.depthEvery)
	defer ticker.Stop()
	for {
		if depth, err := d.cfg.Queue.Depth(ctx); err == nil {
			d.cfg.Metrics.SetSpillQueueApproxMessages(depth.Total())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d *Drainer) warn(msg string, args ...any) {
	if d.cfg.Log != nil {
		d.cfg.Log.Warn(msg, args...)
	}
}
