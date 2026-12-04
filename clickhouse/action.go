package clickhouse

import (
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
)

// ActionType identifies the ClickHouse operation emitted by a Mapper.
type ActionType uint8

const (
	// ActionInsert represents an append-only row insert (including ReplacingMergeTree upserts and tombstones).
	ActionInsert ActionType = iota + 1
	// ActionTruncate represents a synchronized TRUNCATE TABLE barrier.
	ActionTruncate
)

// Action represents a single ClickHouse write or DDL action produced from a CDC event.
type Action struct {
	Type      ActionType
	Database  string
	Table     string
	Operation string
	EventTime time.Time
	Values    map[string]any
	// Version is written to the version metadata column (_version) when the
	// target table has one and Values does not set it.
	Version uint64
	// IsDelete marks a delete or tombstone row. It is written to the
	// is-deleted metadata column (_is_deleted) when the target table has one
	// and Values does not set it, and lets missing non-nullable columns fall
	// back to their zero value.
	IsDelete bool
}

// Batch represents a per-table group of actions ready to be written to ClickHouse.
type Batch struct {
	Database string
	Table    string
	Actions  []Action
	Seqs     []uint64
	ByteSize int64
	FirstLSN pq.LSN
	LastLSN  pq.LSN
	Reason   string
	// Snapshot is true when the batch carries initial-snapshot rows. Every
	// snapshot row shares the same snapshot LSN, so the LSN range cannot
	// identify a snapshot batch.
	Snapshot bool
	// DedupToken, when set, is the insert_deduplication_token to write the
	// batch with. A batch replayed from the spill queue carries the token it
	// was spilled with, so every replay of it uses the same token.
	DedupToken string
}

// BatchResult contains telemetry and outcome details for a completed batch write.
type BatchResult struct {
	Database   string
	Table      string
	RowCount   int
	ByteSize   int64
	FirstLSN   pq.LSN
	LastLSN    pq.LSN
	Duration   time.Duration
	Attempts   int
	DedupToken string
}
