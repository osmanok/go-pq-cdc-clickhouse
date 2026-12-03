package cdc

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAckTracker_OutOfOrderWatermark(t *testing.T) {
	tracker := NewAckTracker()

	var ackedSeqs []uint64
	var mu sync.Mutex
	makeAck := func(id uint64) func() error {
		return func() error {
			mu.Lock()
			ackedSeqs = append(ackedSeqs, id)
			mu.Unlock()
			return nil
		}
	}

	s1 := tracker.Register(makeAck(1))
	s2 := tracker.Register(makeAck(2))
	s3 := tracker.Register(makeAck(3))
	assert.Equal(t, uint64(3), tracker.Pending())

	// Complete seq 2 and seq 3 before seq 1 -> nothing should be acked yet.
	require.NoError(t, tracker.MarkDone(s2))
	require.NoError(t, tracker.MarkDone(s3))
	assert.Empty(t, ackedSeqs)
	assert.Equal(t, uint64(3), tracker.Pending())

	// Completing seq 1 advances watermark across 1, 2, 3 in strict order.
	require.NoError(t, tracker.MarkDone(s1))
	assert.Equal(t, []uint64{1, 2, 3}, ackedSeqs)
	assert.Equal(t, uint64(0), tracker.Pending())
}

func TestAckTracker_MultiPartAndIdempotency(t *testing.T) {
	tracker := NewAckTracker()

	var count atomic.Int64
	s1 := tracker.Register(func() error {
		count.Add(1)
		return nil
	})
	require.NoError(t, tracker.SetParts(s1, 2))

	require.NoError(t, tracker.MarkDone(s1))
	assert.Equal(t, int64(0), count.Load())

	require.NoError(t, tracker.MarkDone(s1))
	assert.Equal(t, int64(1), count.Load())

	// Extra MarkDone calls must be harmless no-ops.
	require.NoError(t, tracker.MarkDone(s1))
	assert.Equal(t, int64(1), count.Load())

	// SetParts(seq, 0) immediately retires skipped messages.
	s2 := tracker.Register(func() error {
		count.Add(1)
		return nil
	})
	require.NoError(t, tracker.SetParts(s2, 0))
	assert.Equal(t, int64(2), count.Load())
}

func TestAckTracker_Concurrent20TablesStress(t *testing.T) {
	const totalEvents = 2000
	const numTables = 20

	tracker := NewAckTracker()
	completed := make([]atomic.Bool, totalEvents+1)
	var highestAcked atomic.Uint64
	var orderViolated atomic.Bool

	tableSeqs := make([][]uint64, numTables)
	for i := 1; i <= totalEvents; i++ {
		idx := uint64(i)
		seq := tracker.Register(func() error {
			// Every seq <= idx MUST already be marked completed.
			if !completed[idx].Load() {
				orderViolated.Store(true)
			}
			prev := highestAcked.Swap(idx)
			if prev+1 != idx {
				orderViolated.Store(true)
			}
			return nil
		})
		require.Equal(t, idx, seq)
		table := i % numTables
		tableSeqs[table] = append(tableSeqs[table], seq)
	}

	var wg sync.WaitGroup
	for tbl := range numTables {
		seqs := tableSeqs[tbl]
		wg.Add(1)
		go func(items []uint64) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(len(items)+1), 42))
			for offset := 0; offset < len(items); {
				batchSize := 1 + rng.IntN(15)
				end := min(offset+batchSize, len(items))
				batch := items[offset:end]
				for _, s := range batch {
					completed[s].Store(true)
				}
				require.NoError(t, tracker.MarkDone(batch...))
				offset = end
			}
		}(seqs)
	}
	wg.Wait()

	assert.False(t, orderViolated.Load())
	assert.Equal(t, uint64(totalEvents), highestAcked.Load())
	assert.Equal(t, uint64(0), tracker.Pending())
}
