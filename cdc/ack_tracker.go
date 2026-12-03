package cdc

import (
	"errors"
	"sync"
)

type ackEntry struct {
	ack       func() error
	remaining int
	done      bool
}

// AckTracker maintains a contiguous global LSN watermark across concurrent
// per-table batchers. An event's Ack() callback is invoked only after every
// event at or before its sequence number has been durably written.
//
// In go-pq-cdc, Ack() updates both confirmedXLogPos and an internal acked
// counter; therefore AckTracker invokes every contiguous Ack() strictly in
// registration order.
type AckTracker struct {
	mu      sync.Mutex
	ackMu   sync.Mutex
	nextSeq uint64
	headSeq uint64
	entries map[uint64]*ackEntry
}

// NewAckTracker creates an initialized AckTracker.
func NewAckTracker() *AckTracker {
	return &AckTracker{
		nextSeq: 1,
		headSeq: 1,
		entries: make(map[uint64]*ackEntry),
	}
}

// Register assigns the next monotonic sequence number to an incoming CDC event
// and records its Ack callback with an initial reference count of 1.
func (t *AckTracker) Register(ack func() error) uint64 {
	t.mu.Lock()
	seq := t.nextSeq
	t.nextSeq++
	t.entries[seq] = &ackEntry{
		ack:       ack,
		remaining: 1,
	}
	t.mu.Unlock()
	return seq
}

// SetParts adjusts the number of downstream actions that must complete before
// seq is considered done (e.g. when a single WAL event fans out to multiple rows).
// If parts <= 0, seq is immediately marked done and any contiguous watermark is advanced.
func (t *AckTracker) SetParts(seq uint64, parts int) error {
	if parts <= 0 {
		return t.MarkDone(seq)
	}
	t.mu.Lock()
	if e, ok := t.entries[seq]; ok && !e.done {
		e.remaining = parts
	}
	t.mu.Unlock()
	return nil
}

// MarkDone decrements the remaining part count for each seq in seqs, advances the
// contiguous watermark, and invokes all newly contiguous Ack callbacks in order.
func (t *AckTracker) MarkDone(seqs ...uint64) error {
	if len(seqs) == 0 {
		return nil
	}

	// ackMu is taken before mu and held until the callbacks have run: a caller
	// that collected later seqs must not invoke them before an earlier caller
	// has invoked its own. Lock order is always ackMu, then mu.
	t.ackMu.Lock()
	defer t.ackMu.Unlock()

	var toAck []func() error

	t.mu.Lock()
	for _, seq := range seqs {
		e, ok := t.entries[seq]
		if !ok || e.done {
			continue
		}
		e.remaining--
		if e.remaining <= 0 {
			e.done = true
		}
	}

	for {
		e, ok := t.entries[t.headSeq]
		if !ok || !e.done {
			break
		}
		if e.ack != nil {
			toAck = append(toAck, e.ack)
		}
		delete(t.entries, t.headSeq)
		t.headSeq++
	}
	t.mu.Unlock()

	if len(toAck) == 0 {
		return nil
	}

	var errs []error
	for _, ack := range toAck {
		if err := ack(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Pending returns the number of registered sequence numbers not yet retired
// behind the contiguous watermark.
func (t *AckTracker) Pending() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.nextSeq - t.headSeq
}
