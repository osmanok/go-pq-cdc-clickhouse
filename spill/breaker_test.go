package spill

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTestBreaker(after time.Duration) (*Breaker, *fakeClock, *[]bool) {
	clock := &fakeClock{now: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
	var changes []bool
	b := NewBreaker(after, clock.Now, func(open bool) { changes = append(changes, open) })
	return b, clock, &changes
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

var _ writer.RetryGate = (*Breaker)(nil)

func TestBreaker_OpensAfterUninterruptedFailures(t *testing.T) {
	b, clock, changes := newTestBreaker(2 * time.Minute)
	opened := b.Opened()

	b.Failure()
	assert.False(t, b.IsOpen(), "a single failure does not open the circuit")
	clock.Advance(2*time.Minute - time.Nanosecond)
	b.Failure()
	assert.False(t, b.IsOpen(), "just before 'after'")
	assert.False(t, isClosed(opened))

	clock.Advance(time.Nanosecond)
	b.Failure()
	assert.True(t, b.IsOpen(), "exactly at 'after'")
	assert.True(t, isClosed(opened), "retry loops waiting on Opened are woken")
	assert.Equal(t, []bool{true}, *changes)
}

func TestBreaker_SuccessResetsTheFailureWindow(t *testing.T) {
	b, clock, _ := newTestBreaker(time.Minute)
	b.Failure()
	clock.Advance(50 * time.Second)
	b.Success()
	clock.Advance(50 * time.Second)
	b.Failure()
	assert.False(t, b.IsOpen(), "the window restarted at the second failure")
	clock.Advance(time.Minute)
	b.Failure()
	assert.True(t, b.IsOpen())
}

func TestBreaker_FailuresWhileOpenAreNoOps(t *testing.T) {
	b, clock, changes := newTestBreaker(time.Second)
	b.Failure()
	clock.Advance(time.Second)
	b.Failure()
	require.True(t, b.IsOpen())
	b.Failure()
	b.Success()
	assert.True(t, b.IsOpen(), "only the probe closes an open circuit")
	assert.Equal(t, []bool{true}, *changes)
}

func TestBreaker_ProbeClosesOnlyOnSuccess(t *testing.T) {
	ctx := context.Background()
	b, clock, changes := newTestBreaker(time.Second)
	pings := 0
	failing := func(context.Context) error { pings++; return errors.New("down") }
	healthy := func(context.Context) error { pings++; return nil }

	b.Probe(ctx, healthy)
	assert.Equal(t, 0, pings, "a closed circuit is not probed")

	b.Failure()
	clock.Advance(time.Second)
	b.Failure()
	require.True(t, b.IsOpen())

	b.Probe(ctx, failing)
	assert.True(t, b.IsOpen())
	b.Probe(ctx, healthy)
	assert.False(t, b.IsOpen())
	assert.Equal(t, 2, pings)
	assert.Equal(t, []bool{true, false}, *changes)

	opened := b.Opened()
	assert.False(t, isClosed(opened), "a closed circuit hands out a fresh channel")

	b.Failure()
	assert.False(t, b.IsOpen(), "the failure window starts over after closing")
	clock.Advance(time.Second)
	b.Failure()
	assert.True(t, b.IsOpen())
	assert.True(t, isClosed(opened))
}

func TestBreaker_RunProbeStopsWithContext(t *testing.T) {
	b, clock, _ := newTestBreaker(time.Second)
	b.Failure()
	clock.Advance(time.Second)
	b.Failure()
	require.True(t, b.IsOpen())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.RunProbe(ctx, time.Millisecond, func(context.Context) error { return nil })
	}()
	require.Eventually(t, func() bool { return !b.IsOpen() }, 2*time.Second, time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunProbe did not stop")
	}
}

func TestBreaker_ConcurrentUse(t *testing.T) {
	b := NewBreaker(time.Nanosecond, time.Now, nil)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				b.Failure()
				b.Success()
				_ = b.IsOpen()
				_ = b.Opened()
				b.Probe(context.Background(), func(context.Context) error { return nil })
			}
		}()
	}
	wg.Wait()
}
