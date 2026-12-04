package spill

import (
	"context"
	"sync"
	"time"
)

// Breaker is the spill circuit. It opens after retryable ClickHouse write
// errors have lasted 'after' with no successful write in between; while it is
// open, batches go to the queue instead of ClickHouse. Only a successful
// probe closes it. It implements writer.RetryGate.
type Breaker struct {
	mu           sync.Mutex
	now          func() time.Time
	after        time.Duration
	failingSince time.Time
	open         bool
	opened       chan struct{} // closed while the circuit is open
	onChange     func(open bool)
	successes    uint64
}

// Successes counts successful ClickHouse writes and successful probes.
func (b *Breaker) Successes() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.successes
}

// NewBreaker creates a closed Breaker. onChange, if set, is called with the
// new state on every transition.
func NewBreaker(after time.Duration, now func() time.Time, onChange func(open bool)) *Breaker {
	return &Breaker{now: now, after: after, opened: make(chan struct{}), onChange: onChange}
}

// Failure records a retryable write error.
func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.open {
		return
	}
	now := b.now()
	if b.failingSince.IsZero() {
		b.failingSince = now
	}
	if now.Sub(b.failingSince) >= b.after {
		b.open = true
		close(b.opened)
		b.notify()
	}
}

// Success records a successful write; it restarts the failure window.
func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.successes++
	if !b.open {
		b.failingSince = time.Time{}
	}
}

// IsOpen reports whether batches should go to the queue.
func (b *Breaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.open
}

// Opened returns a channel that is closed once the circuit is open.
func (b *Breaker) Opened() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.opened
}

// Probe pings ClickHouse while the circuit is open and closes it on success.
func (b *Breaker) Probe(ctx context.Context, ping func(context.Context) error) {
	if !b.IsOpen() || ping(ctx) != nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.open {
		b.open = false
		b.successes++
		b.failingSince = time.Time{}
		b.opened = make(chan struct{})
		b.notify()
	}
}

// RunProbe calls Probe every interval until ctx is done.
func (b *Breaker) RunProbe(ctx context.Context, interval time.Duration, ping func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, interval)
			b.Probe(pingCtx, ping)
			cancel()
		}
	}
}

func (b *Breaker) notify() {
	if b.onChange != nil {
		b.onChange(b.open)
	}
}
