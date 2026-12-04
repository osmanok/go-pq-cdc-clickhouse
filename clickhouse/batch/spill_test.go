package batch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptWriter returns its scripted errors in order, then succeeds.
type scriptWriter struct {
	mu     sync.Mutex
	errs   []error
	writes int
}

func (w *scriptWriter) WriteBatch(_ context.Context, b *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	res := &clickhouse.BatchResult{Database: b.Database, Table: b.Table, RowCount: len(b.Actions)}
	if len(w.errs) > 0 {
		err := w.errs[0]
		w.errs = w.errs[1:]
		return res, err
	}
	return res, nil
}
func (w *scriptWriter) TruncateTable(context.Context, string, string) error { return nil }
func (w *scriptWriter) Close() error                                        { return nil }
func (w *scriptWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

// fakeSpiller is open while open is set; Spill returns its scripted errors in order.
type fakeSpiller struct {
	open    atomic.Bool
	mu      sync.Mutex
	errs    []error
	calls   int
	spilled []*clickhouse.Batch
	// acked reports whether the batch was acknowledged when Spill was called.
	ackedAtCall []uint64
	pending     func() uint64
}

func (s *fakeSpiller) Active() bool { return s.open.Load() }
func (s *fakeSpiller) Spill(_ context.Context, b *clickhouse.Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.pending != nil {
		s.ackedAtCall = append(s.ackedAtCall, s.pending())
	}
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		return err
	}
	s.spilled = append(s.spilled, b)
	return nil
}
func (s *fakeSpiller) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type spillHarness struct {
	m       *Manager
	w       *scriptWriter
	s       *fakeSpiller
	tracker *chcdc.AckTracker
	acked   *atomic.Int32
	fatal   *atomic.Value
}

func newSpillHarness(t *testing.T, writerErrs []error, spillErrs []error, open bool) *spillHarness {
	t.Helper()
	h := &spillHarness{
		w:       &scriptWriter{errs: writerErrs},
		s:       &fakeSpiller{errs: spillErrs},
		tracker: chcdc.NewAckTracker(),
		acked:   &atomic.Int32{},
		fatal:   &atomic.Value{},
	}
	h.s.open.Store(open)
	h.s.pending = h.tracker.Pending
	cfg := config.BatchConfig{}
	cfg.SetDefault()
	h.m = NewManager(cfg, h.w, h.tracker, nil, nil, func(err error) { h.fatal.Store(err) }, nil)
	h.m.SetSpill(h.s)
	h.m.spillBackoff = time.Millisecond
	return h
}

// flushOne registers two WAL events and flushes them as one batch.
func (h *spillHarness) flushOne(t *testing.T, ctx context.Context, snapshot bool) error {
	t.Helper()
	for i := range 2 {
		seq := uint64(0)
		if !snapshot {
			seq = h.tracker.Register(func() error { h.acked.Add(1); return nil })
		}
		a := clickhouse.Action{Type: clickhouse.ActionInsert, Database: "analytics", Table: "users",
			Values: map[string]any{"id": int64(i)}, Version: uint64(100 + i)}
		require.NoError(t, h.m.Add(ctx, a, seq, 100, snapshot))
	}
	return h.m.FlushTable(ctx, "analytics", "users")
}

func TestSpill_OpenCircuitSpillsWithoutTryingClickHouse(t *testing.T) {
	h := newSpillHarness(t, nil, nil, true)
	require.NoError(t, h.flushOne(t, context.Background(), false))

	assert.Equal(t, 0, h.w.count(), "ClickHouse is not tried while the circuit is open")
	assert.Equal(t, 1, h.s.count())
	assert.Equal(t, int32(2), h.acked.Load(), "both WAL events acked after the spill")
	assert.Equal(t, []uint64{2}, h.s.ackedAtCall, "nothing acked before the spill returned")
	assert.Zero(t, h.m.BufferedBytes())
}

func TestSpill_SendFailureIsRetriedWithoutAck(t *testing.T) {
	sendErr := errors.New("sqs unavailable")
	h := newSpillHarness(t, nil, []error{sendErr, sendErr, sendErr}, true)
	require.NoError(t, h.flushOne(t, context.Background(), false))

	assert.Equal(t, 4, h.s.count())
	assert.Equal(t, []uint64{2, 2, 2, 2}, h.s.ackedAtCall, "no ack while sends fail")
	assert.Equal(t, int32(2), h.acked.Load())
	assert.Nil(t, h.fatal.Load())
}

func TestSpill_SendFailingUntilShutdownNeverAcks(t *testing.T) {
	h := newSpillHarness(t, nil, nil, true)
	h.s.errs = make([]error, 1_000_000)
	for i := range h.s.errs {
		h.s.errs[i] = errors.New("sqs unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := h.flushOne(t, ctx, false)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, int32(0), h.acked.Load(), "nothing dropped, nothing acked")
	assert.Equal(t, uint64(2), h.tracker.Pending())
}

func TestSpill_CircuitOpeningDuringRetriesSpillsTheBatch(t *testing.T) {
	h := newSpillHarness(t, []error{fmt.Errorf("%w: %w", writer.ErrCircuitOpen, io.EOF)}, nil, false)
	h.m.writer = writerFunc(func(ctx context.Context, b *clickhouse.Batch) (*clickhouse.BatchResult, error) {
		h.s.open.Store(true) // the circuit opens while this write retries
		return h.w.WriteBatch(ctx, b)
	})
	require.NoError(t, h.flushOne(t, context.Background(), false))
	assert.Equal(t, 1, h.w.count())
	assert.Equal(t, 1, h.s.count())
	assert.Equal(t, int32(2), h.acked.Load())
}

// With retry.maxAttempts > 0 a retryable error comes back from the writer.
// While spill is enabled it must not reach the permanent-error path.
func TestSpill_ExhaustedRetryableErrorIsRetriedNotFatal(t *testing.T) {
	h := newSpillHarness(t, []error{io.EOF, io.EOF}, nil, false)
	require.NoError(t, h.flushOne(t, context.Background(), false))
	assert.Equal(t, 3, h.w.count())
	assert.Equal(t, 0, h.s.count(), "the circuit never opened")
	assert.Nil(t, h.fatal.Load())
	assert.Equal(t, int32(2), h.acked.Load())
}

func TestSpill_PermanentErrorIsNeverSpilled(t *testing.T) {
	permanent := errors.New("Code: 53. type mismatch")
	h := newSpillHarness(t, []error{permanent}, nil, false)
	err := h.flushOne(t, context.Background(), false)
	require.Error(t, err)
	assert.Equal(t, 0, h.s.count())
	assert.ErrorIs(t, h.fatal.Load().(error), permanent, "the existing fail_fast path")
	assert.Equal(t, int32(0), h.acked.Load())
}

func TestSpill_NotSpillableBatchStaysOnClickHouse(t *testing.T) {
	notSpillable := fmt.Errorf("%w: %w", spill.ErrNotSpillable, spill.ErrUnsupportedValue)
	h := newSpillHarness(t, []error{fmt.Errorf("%w: %w", writer.ErrCircuitOpen, io.EOF)}, []error{notSpillable}, true)
	require.NoError(t, h.flushOne(t, context.Background(), false))
	assert.Equal(t, 1, h.s.count(), "spill is tried once")
	assert.Equal(t, 2, h.w.count(), "then the batch keeps retrying ClickHouse")
	assert.Equal(t, int32(2), h.acked.Load(), "acked only after the ClickHouse write")
}

func TestSpill_SnapshotBatchesAreNeverSpilled(t *testing.T) {
	h := newSpillHarness(t, nil, nil, true)
	require.NoError(t, h.flushOne(t, context.Background(), true))
	assert.Equal(t, 0, h.s.count())
	assert.Equal(t, 1, h.w.count())
}

func TestSpill_DisabledKeepsTodaysBehaviour(t *testing.T) {
	h := newSpillHarness(t, []error{io.EOF}, nil, false)
	h.m.SetSpill(nil)
	err := h.flushOne(t, context.Background(), false)
	require.Error(t, err, "without spill a returned error takes the existing path")
	assert.NotNil(t, h.fatal.Load())
}

type writerFunc func(context.Context, *clickhouse.Batch) (*clickhouse.BatchResult, error)

func (f writerFunc) WriteBatch(ctx context.Context, b *clickhouse.Batch) (*clickhouse.BatchResult, error) {
	return f(ctx, b)
}
func (f writerFunc) TruncateTable(context.Context, string, string) error { return nil }
func (f writerFunc) Close() error                                        { return nil }
