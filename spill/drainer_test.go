package spill

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// release makes in-flight messages visible again, as a visibility timeout would.
func (q *memQueue) release() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inFlight = map[string]bool{}
}

type drainWriter struct {
	mu      sync.Mutex
	errs    []error
	batches []*clickhouse.Batch
}

func (w *drainWriter) WriteBatch(_ context.Context, b *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.errs) > 0 {
		err := w.errs[0]
		w.errs = w.errs[1:]
		return nil, err
	}
	w.batches = append(w.batches, b)
	return &clickhouse.BatchResult{}, nil
}
func (w *drainWriter) TruncateTable(context.Context, string, string) error { return nil }
func (w *drainWriter) Close() error                                        { return nil }
func (w *drainWriter) written() []*clickhouse.Batch {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]*clickhouse.Batch(nil), w.batches...)
}

type drainHarness struct {
	q       *memQueue
	w       *drainWriter
	b       *Breaker
	clock   *fakeClock
	m       *metric.Metrics
	d       *Drainer
	codec   *Codec
	stop    context.CancelFunc
	stopped chan struct{}
}

func newDrainHarness(t *testing.T) *drainHarness {
	t.Helper()
	b, clock, _ := newTestBreaker(time.Second)
	h := &drainHarness{q: newMemQueue(), w: &drainWriter{}, b: b, clock: clock, m: metric.New(), codec: newTestCodec(t, 64*1024)}
	h.d = NewDrainer(DrainerConfig{
		Codec: h.codec, Queue: h.q, Writer: h.w, Breaker: h.b, Metrics: h.m,
		Concurrency: 2, Wait: time.Millisecond, Visibility: time.Minute,
	})
	h.d.idle = time.Millisecond
	h.d.depthEvery = time.Millisecond
	return h
}

func (h *drainHarness) start() {
	ctx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	h.stopped = make(chan struct{})
	go func() {
		defer close(h.stopped)
		h.d.Run(ctx)
	}()
}

func (h *drainHarness) shutdown(t *testing.T) {
	t.Helper()
	h.stop()
	select {
	case <-h.stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("drainer did not stop")
	}
}

func (h *drainHarness) spill(t *testing.T, batches ...*clickhouse.Batch) {
	t.Helper()
	for _, b := range batches {
		msgs, err := h.codec.Encode(b)
		require.NoError(t, err)
		require.NoError(t, h.q.Send(context.Background(), msgs))
	}
}

func (h *drainHarness) openCircuit() {
	h.b.Failure()
	h.clock.Advance(time.Second)
	h.b.Failure()
}

func TestDrainer_ReplaysAndDeletes(t *testing.T) {
	h := newDrainHarness(t)
	h.spill(t, testBatch(testAction(1, "a"), testAction(2, "b")), testBatch(testAction(3, "c")))
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool { return h.q.size() == 0 }, 2*time.Second, time.Millisecond)
	written := h.w.written()
	require.Len(t, written, 2)
	rows := 0
	for _, b := range written {
		assert.NotEmpty(t, b.DedupToken, "replayed with the spilled token")
		assert.Empty(t, b.Seqs)
		rows += len(b.Actions)
	}
	assert.Equal(t, 3, rows)
	assert.InDelta(t, 3, testutil.ToFloat64(h.m.DrainedRowsTotal.WithLabelValues(testDB, testTable)), 0)
	require.Eventually(t, func() bool { return testutil.ToFloat64(h.m.SpillQueueApproxMessages) == 0 }, time.Second, time.Millisecond)
}

func TestDrainer_WaitsWhileTheCircuitIsOpen(t *testing.T) {
	h := newDrainHarness(t)
	h.openCircuit()
	h.spill(t, testBatch(testAction(1, "a")))
	h.start()
	defer h.shutdown(t)

	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, 1, h.q.size(), "nothing is drained while ClickHouse is down")
	assert.Empty(t, h.w.written())
	require.Eventually(t, func() bool { return testutil.ToFloat64(h.m.SpillQueueApproxMessages) == 1 }, time.Second, time.Millisecond)

	h.b.Probe(context.Background(), func(context.Context) error { return nil })
	require.Eventually(t, func() bool { return h.q.size() == 0 }, 2*time.Second, time.Millisecond)
}

func TestDrainer_FailedWriteKeepsTheMessage(t *testing.T) {
	h := newDrainHarness(t)
	h.w.errs = []error{io.EOF, errors.New("Code: 53. type mismatch")}
	h.spill(t, testBatch(testAction(1, "a")))
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(h.m.SpillErrorsTotal.WithLabelValues("drain_write")) == 1
	}, 2*time.Second, time.Millisecond)
	assert.Equal(t, 1, h.q.size(), "not deleted: it comes back after the visibility timeout")

	// After a retryable failure the drainer waits for ClickHouse to take a
	// write (see TestDrainer_PausesAfterARetryableFailureUntilASuccess).
	h.b.Success()
	h.q.release()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(h.m.SpillErrorsTotal.WithLabelValues("drain_write")) == 2
	}, 2*time.Second, time.Millisecond)
	assert.Equal(t, 1, h.q.size(), "a permanent error is left for the redrive policy")

	h.q.release()
	require.Eventually(t, func() bool { return h.q.size() == 0 }, 2*time.Second, time.Millisecond)
	assert.Len(t, h.w.written(), 1)
}

func TestDrainer_PoisonMessageIsLeftForRedrive(t *testing.T) {
	h := newDrainHarness(t)
	require.NoError(t, h.q.Send(context.Background(), []OutMessage{{ID: "0", Body: []byte(`{"v":99}`)}}))
	h.spill(t, testBatch(testAction(1, "a")))
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool { return len(h.w.written()) == 1 }, 2*time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(h.m.SpillErrorsTotal.WithLabelValues("decode")) >= 1
	}, 2*time.Second, time.Millisecond)
	assert.Equal(t, 1, h.q.size(), "the poison message stays until SQS moves it to the DLQ")
}

func TestDrainer_ReceiveErrorsDoNotStopIt(t *testing.T) {
	h := newDrainHarness(t)
	h.q.receiveErr = errors.New("throttled")
	h.spill(t, testBatch(testAction(1, "a")))
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(h.m.SpillErrorsTotal.WithLabelValues("receive")) >= 2
	}, 2*time.Second, time.Millisecond)
	h.q.mu.Lock()
	h.q.receiveErr = nil
	h.q.mu.Unlock()
	require.Eventually(t, func() bool { return h.q.size() == 0 }, 2*time.Second, time.Millisecond)
}

func TestDrainer_Idle(t *testing.T) {
	ctx := context.Background()
	h := newDrainHarness(t)

	idle, err := h.d.Idle(ctx)
	require.NoError(t, err)
	assert.True(t, idle, "closed circuit and empty queue")

	h.spill(t, testBatch(testAction(1, "a")))
	idle, err = h.d.Idle(ctx)
	require.NoError(t, err)
	assert.False(t, idle, "messages in the queue")

	h.q.msgs = map[string][]byte{}
	h.openCircuit()
	idle, err = h.d.Idle(ctx)
	require.NoError(t, err)
	assert.False(t, idle, "circuit open")

	h.b.Probe(ctx, func(context.Context) error { return nil })
	h.q.depthErr = errors.New("access denied")
	_, err = h.d.Idle(ctx)
	assert.Error(t, err, "an unknown queue state is not idle")
}

func (q *memQueue) receives() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.receiveCalls
}

// Every receive counts toward the queue's maxReceiveCount. After a retryable
// write failure the drainer must stop receiving until ClickHouse has taken a
// write again, or healthy messages end in the DLQ during an outage.
func TestDrainer_PausesAfterARetryableFailureUntilASuccess(t *testing.T) {
	h := newDrainHarness(t)
	h.w.errs = []error{io.EOF}
	h.spill(t, testBatch(testAction(1, "a")), testBatch(testAction(2, "b")))
	h.d.cfg.Concurrency = 1
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(h.m.SpillErrorsTotal.WithLabelValues("drain_write")) == 1
	}, 2*time.Second, time.Millisecond)
	h.q.release()
	settled := h.q.receives()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, settled, h.q.receives(), "no receives while ClickHouse has not taken a write")
	assert.Equal(t, 2, h.q.size())

	h.b.Success() // a live write succeeded
	require.Eventually(t, func() bool { return h.q.size() == 0 }, 2*time.Second, time.Millisecond)
}

func TestDrainer_PermanentFailureDoesNotPause(t *testing.T) {
	h := newDrainHarness(t)
	h.w.errs = []error{errors.New("Code: 53. type mismatch")}
	h.spill(t, testBatch(testAction(1, "a")), testBatch(testAction(2, "b")))
	h.d.cfg.Concurrency = 1
	h.start()
	defer h.shutdown(t)

	require.Eventually(t, func() bool { return len(h.w.written()) == 1 }, 2*time.Second, time.Millisecond,
		"the next message is drained; the bad one is left for the redrive")
}

func TestBreaker_SuccessesCount(t *testing.T) {
	b, clock, _ := newTestBreaker(time.Second)
	n := b.Successes()
	b.Success()
	assert.Equal(t, n+1, b.Successes())

	b.Failure()
	clock.Advance(time.Second)
	b.Failure()
	b.Probe(context.Background(), func(context.Context) error { return nil })
	assert.Equal(t, n+2, b.Successes(), "a successful probe counts")
}
