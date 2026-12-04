package writer

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeGate opens after openAfter failures.
type fakeGate struct {
	mu        sync.Mutex
	failures  int
	successes int
	openAfter int
	ch        chan struct{}
}

func newFakeGate(openAfter int) *fakeGate {
	return &fakeGate{openAfter: openAfter, ch: make(chan struct{})}
}

func (g *fakeGate) Failure() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failures++
	if g.failures == g.openAfter {
		close(g.ch)
	}
}

func (g *fakeGate) Success() {
	g.mu.Lock()
	g.successes++
	g.mu.Unlock()
}

func (g *fakeGate) IsOpen() bool {
	select {
	case <-g.ch:
		return true
	default:
		return false
	}
}

func (g *fakeGate) Opened() <-chan struct{} { return g.ch }

func gateBatch() *clickhouse.Batch {
	return &clickhouse.Batch{Database: "analytics", Table: "users", FirstLSN: 1, LastLSN: 1,
		Actions: []clickhouse.Action{{Type: clickhouse.ActionInsert, Values: map[string]any{"id": int64(1)}}}}
}

// With maxAttempts 0 the writer would retry forever; the open circuit must
// cut that short so the batch can be spilled.
func TestRetryGate_OpenCircuitStopsUnlimitedRetries(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, sendFailures: 1000, sendErr: io.EOF}
	cfg := testWriterConfig()
	cfg.Retry.MaxAttempts = 0
	w := NewNativeWriter(client, nil, cfg, "slot_a", nil)
	gate := newFakeGate(3)
	w.SetRetryGate(gate, 0)

	_, err := w.WriteBatch(context.Background(), gateBatch())
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrCircuitOpen)
	assert.ErrorIs(t, err, io.EOF, "the last write error is kept")
	assert.Equal(t, 3, gate.failures)
	assert.Len(t, client.batches, 3)
}

// A circuit opened by another writer wakes a retry that is waiting in backoff.
func TestRetryGate_OpenCircuitWakesABackoffWait(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, sendFailures: 1000, sendErr: io.EOF}
	cfg := testWriterConfig()
	cfg.Retry.InitialInterval = time.Hour
	cfg.Retry.MaxInterval = time.Hour
	w := NewNativeWriter(client, nil, cfg, "slot_a", nil)
	gate := newFakeGate(1000)
	w.SetRetryGate(gate, 0)

	errCh := make(chan error, 1)
	go func() {
		_, err := w.WriteBatch(context.Background(), gateBatch())
		errCh <- err
	}()
	require.Eventually(t, func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.failures == 1
	}, 2*time.Second, time.Millisecond)
	close(gate.ch)

	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, ErrCircuitOpen)
	case <-time.After(2 * time.Second):
		t.Fatal("the backoff wait was not woken")
	}
}

func TestRetryGate_SeesSuccessAndIgnoresPermanentErrors(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, sendFailures: 1, sendErr: io.EOF}
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	gate := newFakeGate(1000)
	w.SetRetryGate(gate, 0)

	_, err := w.WriteBatch(context.Background(), gateBatch())
	require.NoError(t, err)
	assert.Equal(t, 1, gate.failures)
	assert.Equal(t, 1, gate.successes)

	permanent := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, sendFailures: 1, sendErr: errors.New("syntax error")}
	w = NewNativeWriter(permanent, nil, testWriterConfig(), "slot_a", nil)
	gate = newFakeGate(1)
	w.SetRetryGate(gate, 0)
	_, err = w.WriteBatch(context.Background(), gateBatch())
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrCircuitOpen)
	assert.Equal(t, 0, gate.failures, "a permanent error is not a ClickHouse outage")
}

func TestWriteBatch_UsesTheBatchDedupToken(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, sendFailures: 1, sendErr: io.EOF}
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	var tokens []string
	w.onToken = func(tok string) { tokens = append(tokens, tok) }

	b := gateBatch()
	b.DedupToken = "slot_a:analytics.users:spill:1-1:1:000000/000001:abcd"
	res, err := w.WriteBatch(context.Background(), b)
	require.NoError(t, err)
	assert.Equal(t, []string{b.DedupToken, b.DedupToken}, tokens, "every attempt uses the stored token")
	assert.Equal(t, b.DedupToken, res.DedupToken)

	disabled := testWriterConfig()
	off := false
	disabled.DedupToken = &off
	w = NewNativeWriter(&mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}}, nil, disabled, "slot_a", nil)
	res, err = w.WriteBatch(context.Background(), b)
	require.NoError(t, err)
	assert.Empty(t, res.DedupToken, "dedupToken: false is respected")
}

// A frozen ClickHouse makes a write hang instead of fail (clickhouse-go only
// times out reads when the context has a deadline). Each attempt therefore
// gets a deadline, so the hang counts as a retryable failure and the circuit
// can open.
func TestRetryGate_HangingWriteCountsAsAFailure(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}, hang: true}
	w := NewNativeWriter(client, nil, testWriterConfig(), "slot_a", nil)
	gate := newFakeGate(2)
	w.SetRetryGate(gate, 20*time.Millisecond)

	done := make(chan error, 1)
	go func() {
		_, err := w.WriteBatch(context.Background(), gateBatch())
		done <- err
	}()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrCircuitOpen)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("a hanging write never reached the circuit breaker")
	}
}

func TestRetryGate_HangingTruncateCountsAsAFailure(t *testing.T) {
	client := &mockClient{schemaCols: [][3]string{{"id", "Int64", ""}}}
	w := NewNativeWriter(hangingExec{client}, nil, testWriterConfig(), "slot_a", nil)
	gate := newFakeGate(2)
	w.SetRetryGate(gate, 20*time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- w.TruncateTable(context.Background(), "analytics", "users") }()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, ErrCircuitOpen)
	case <-time.After(5 * time.Second):
		t.Fatal("a hanging truncate never reached the circuit breaker")
	}
}

type hangingExec struct{ *mockClient }

func (h hangingExec) Exec(ctx context.Context, _ string, _ ...any) error {
	<-ctx.Done()
	return ctx.Err()
}
