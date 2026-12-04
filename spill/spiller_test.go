package spill

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memQueue is an in-memory Queue. Received messages stay until deleted.
type memQueue struct {
	mu         sync.Mutex
	msgs       map[string][]byte
	order      []string
	inFlight   map[string]bool
	next       int
	sendErr    error
	receiveErr error
	depthErr   error
	deleted    []string

	receiveCalls int
}

func newMemQueue() *memQueue {
	return &memQueue{msgs: map[string][]byte{}, inFlight: map[string]bool{}}
}

func (q *memQueue) Send(_ context.Context, msgs []OutMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sendErr != nil {
		return q.sendErr
	}
	for _, m := range msgs {
		q.next++
		id := fmt.Sprintf("m%d", q.next)
		q.msgs[id] = m.Body
		q.order = append(q.order, id)
	}
	return nil
}

func (q *memQueue) Receive(ctx context.Context, max int, _, _ time.Duration) ([]InMessage, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.receiveCalls++
	if q.receiveErr != nil {
		return nil, q.receiveErr
	}
	var out []InMessage
	for _, id := range q.order {
		if len(out) == max {
			break
		}
		if _, ok := q.msgs[id]; ok && !q.inFlight[id] {
			q.inFlight[id] = true
			out = append(out, InMessage{MessageID: id, ReceiptHandle: id, Body: q.msgs[id]})
		}
	}
	if len(out) == 0 {
		q.mu.Unlock()
		select { // a short long-poll
		case <-ctx.Done():
		case <-time.After(5 * time.Millisecond):
		}
		q.mu.Lock()
	}
	return out, nil
}

func (q *memQueue) Delete(_ context.Context, handle string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.msgs, handle)
	delete(q.inFlight, handle)
	q.deleted = append(q.deleted, handle)
	return nil
}

func (q *memQueue) Depth(context.Context) (Depth, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.depthErr != nil {
		return Depth{}, q.depthErr
	}
	var d Depth
	for id := range q.msgs {
		if q.inFlight[id] {
			d.NotVisible++
		} else {
			d.Visible++
		}
	}
	return d, nil
}

func (q *memQueue) size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.msgs)
}

func openBreaker() *Breaker {
	b := NewBreaker(0, time.Now, nil)
	b.Failure()
	return b
}

func TestSpiller_SendsEveryChunk(t *testing.T) {
	q := newMemQueue()
	m := metric.New()
	s := NewSpiller(newTestCodec(t, 2048), q, openBreaker(), m, nil)
	assert.True(t, s.Active())

	require.NoError(t, s.Spill(context.Background(), testBatch(testAction(1, strings.Repeat("a", 1500)), testAction(2, strings.Repeat("b", 1500)))))
	assert.Equal(t, 2, q.size(), "one message per chunk")
	assert.InDelta(t, 2, testutil.ToFloat64(m.SpilledRowsTotal.WithLabelValues(testDB, testTable)), 0)
}

func TestSpiller_SendFailureIsAnError(t *testing.T) {
	q := newMemQueue()
	q.sendErr = errors.New("throttled")
	m := metric.New()
	s := NewSpiller(newTestCodec(t, 4096), q, openBreaker(), m, nil)

	err := s.Spill(context.Background(), testBatch(testAction(1, "x")))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNotSpillable, "a send failure is retried, not given up")
	assert.InDelta(t, 1, testutil.ToFloat64(m.SpillErrorsTotal.WithLabelValues("send")), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(m.SpilledRowsTotal.WithLabelValues(testDB, testTable)), 0)
}

func TestSpiller_NotSpillableIsNotSent(t *testing.T) {
	q := newMemQueue()
	m := metric.New()
	s := NewSpiller(newTestCodec(t, 4096), q, openBreaker(), m, nil)
	b := testBatch(testAction(1, "x"))
	b.Snapshot = true

	err := s.Spill(context.Background(), b)
	assert.ErrorIs(t, err, ErrNotSpillable)
	assert.Zero(t, q.size())
	assert.InDelta(t, 1, testutil.ToFloat64(m.SpillErrorsTotal.WithLabelValues("not_spillable")), 0)
}

func TestSpiller_InactiveWhileClosed(t *testing.T) {
	s := NewSpiller(newTestCodec(t, 4096), newMemQueue(), NewBreaker(time.Minute, time.Now, nil), nil, nil)
	assert.False(t, s.Active())
}
