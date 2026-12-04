package cdc

import (
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
)

// Operation identifies the PostgreSQL CDC or Snapshot event type.
type Operation string

const (
	OperationSnapshot Operation = "r"
	OperationInsert   Operation = "c"
	OperationUpdate   Operation = "u"
	OperationDelete   Operation = "d"
	OperationTruncate Operation = "t"
)

// Message is a normalized PostgreSQL CDC or Snapshot event passed to a Mapper.
type Message struct {
	Operation Operation
	Schema    string
	Table     string
	EventTime time.Time
	LSN       pq.LSN
	CommitLSN pq.LSN
	XID       uint32
	Relation  *format.Relation
	// PrimaryKey is the table's real primary key when the connector looked it
	// up (REPLICA IDENTITY FULL, where the relation flags every column as a
	// key). Nil otherwise.
	PrimaryKey            []string
	NewData               map[string]any
	OldData               map[string]any
	UnchangedToastColumns []string
	TruncateCascade       bool
	TruncateRelations     []*format.Relation
	RawMessage            any
}
