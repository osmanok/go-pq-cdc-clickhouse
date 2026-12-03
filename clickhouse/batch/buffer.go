package batch

import (
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
)

type tableBuffer struct {
	database  string
	table     string
	actions   []clickhouse.Action
	seqs      []uint64
	byteSize  int64
	firstLSN  pq.LSN
	lastLSN   pq.LSN
	snapshot  bool
	createdAt time.Time
	flushMu   sync.Mutex     // serializes ClickHouse writes for this specific table
	wg        sync.WaitGroup // tracks in-flight async flushes for this table
}

func newTableBuffer(database, table string) *tableBuffer {
	return &tableBuffer{
		database: database,
		table:    table,
	}
}

func (b *tableBuffer) append(action clickhouse.Action, seq uint64, lsn pq.LSN, isSnapshot bool, estimatedBytes int64, now time.Time) {
	if len(b.actions) == 0 {
		b.createdAt = now
		b.firstLSN = lsn
	}
	if isSnapshot {
		b.snapshot = true
	}
	b.actions = append(b.actions, action)
	if seq > 0 {
		b.seqs = append(b.seqs, seq)
	}
	b.byteSize += estimatedBytes
	if lsn > b.lastLSN {
		b.lastLSN = lsn
	}
}

func (b *tableBuffer) drain(reason string) *clickhouse.Batch {
	if len(b.actions) == 0 {
		return nil
	}
	batch := &clickhouse.Batch{
		Database: b.database,
		Table:    b.table,
		Actions:  b.actions,
		Seqs:     b.seqs,
		ByteSize: b.byteSize,
		FirstLSN: b.firstLSN,
		LastLSN:  b.lastLSN,
		Reason:   reason,
		Snapshot: b.snapshot,
	}
	b.actions = nil
	b.seqs = nil
	b.byteSize = 0
	b.firstLSN = 0
	b.lastLSN = 0
	b.snapshot = false
	b.createdAt = time.Time{}
	return batch
}

// EstimateActionBytes returns a fast, conservative in-memory size estimate for backpressure accounting.
func EstimateActionBytes(a clickhouse.Action) int64 {
	const baseRowBytes int64 = 64
	total := baseRowBytes
	for k, v := range a.Values {
		total += int64(len(k)) + estimateValueBytes(v)
	}
	return total
}

func estimateValueBytes(v any) int64 {
	if v == nil {
		return 1
	}
	switch x := v.(type) {
	case string:
		return int64(len(x)) + 16
	case []byte:
		return int64(len(x)) + 24
	case bool, int8, uint8:
		return 1
	case int16, uint16:
		return 2
	case int32, uint32, float32:
		return 4
	case int, int64, uint, uint64, float64, time.Time:
		return 16
	case [16]byte:
		return 16
	case []any:
		n := int64(24)
		for _, elem := range x {
			n += estimateValueBytes(elem)
		}
		return n
	case map[string]any:
		n := int64(48)
		for k, elem := range x {
			n += int64(len(k)) + estimateValueBytes(elem)
		}
		return n
	default:
		return int64(len(fmt.Sprintf("%v", v))) + 16
	}
}
