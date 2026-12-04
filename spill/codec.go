package spill

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
)

// SchemaVersion is the envelope version this codec writes and accepts.
const SchemaVersion = 1

const (
	// DefaultMaxRows caps the rows in one message.
	DefaultMaxRows = 100_000
	// ReplayReason is the Batch.Reason of a batch decoded from the queue.
	ReplayReason = "drain"

	maxColumns         = 1600 // PostgreSQL's column limit
	maxColumnNameBytes = 255
	maxChunks          = 999_999
	maxTokenBytes      = 1024
	maxSlotNameBytes   = 63 // PostgreSQL NAMEDATALEN - 1
)

var (
	// ErrNotSpillable wraps every reason a batch cannot be spilled. Such a
	// batch stays on the ClickHouse retry path, so nothing is lost.
	ErrNotSpillable   = errors.New("batch cannot be spilled")
	ErrSnapshotBatch  = errors.New("snapshot batches are never spilled")
	ErrUnmappedTarget = errors.New("target table is not mapped in the configuration")
	ErrRowTooLarge    = errors.New("a single row does not fit in clickhouse.spill.maxMessageBytes")
	// ErrSelfCheck: an encoded message did not decode. A batch is acknowledged
	// once spilled, so a message that would be refused on replay is never sent.
	ErrSelfCheck = errors.New("encoded message failed to decode")

	// ErrInvalidMessage wraps every reason a received message is refused.
	// Its text never contains row data.
	ErrInvalidMessage = errors.New("invalid spill message")

	chunkRe           = regexp.MustCompile(`^[0-9]{6}/[0-9]{6}$`)
	allowedOperations = map[string]bool{"": true, "c": true, "u": true, "d": true, "r": true}
)

func notSpillable(reason error, format string, args ...any) error {
	return fmt.Errorf("%w: %w: %s", ErrNotSpillable, reason, fmt.Sprintf(format, args...))
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidMessage, fmt.Sprintf(format, args...))
}

// CodecConfig configures a Codec.
type CodecConfig struct {
	// SlotName is part of every dedup token; a message from another slot is refused.
	SlotName string
	// MaxMessageBytes caps every encoded body.
	MaxMessageBytes int
	// TargetAllowed is the target table allowlist, checked on encode and on
	// decode. Use config.ClickHouseConfig.SpillTargetAllowed.
	TargetAllowed func(database, table string) bool
	// MaxRows caps the rows in one message. 0 means DefaultMaxRows.
	MaxRows int
}

// Codec turns a batch into plain-JSON queue messages and back. It is safe
// for concurrent use.
type Codec struct {
	slot     string
	maxBytes int
	maxRows  int
	allowed  func(database, table string) bool
	// allowedOnDecode is allowed; tests replace it.
	allowedOnDecode func(database, table string) bool
}

// Decoded is one message decoded from the queue.
type Decoded struct {
	// Batch carries no WAL sequences (they were acknowledged when the batch
	// was spilled) and has DedupToken set to the message's token.
	Batch      *clickhouse.Batch
	Token      string
	ChunkIndex int
	ChunkCount int
}

// NewCodec validates cfg and creates a Codec.
func NewCodec(cfg CodecConfig) (*Codec, error) {
	switch {
	case cfg.SlotName == "" || len(cfg.SlotName) > maxSlotNameBytes:
		return nil, fmt.Errorf("spill codec: slot name must be 1 to %d bytes", maxSlotNameBytes)
	case cfg.MaxMessageBytes < config.SpillMinMessageBytes || cfg.MaxMessageBytes > config.SpillMaxMessageBytes:
		return nil, fmt.Errorf("spill codec: max message bytes must be between %d and %d", config.SpillMinMessageBytes, config.SpillMaxMessageBytes)
	case cfg.TargetAllowed == nil:
		return nil, errors.New("spill codec: a target allowlist is required")
	case cfg.MaxRows < 0:
		return nil, errors.New("spill codec: max rows cannot be negative")
	}
	c := &Codec{slot: cfg.SlotName, maxBytes: cfg.MaxMessageBytes, maxRows: cfg.MaxRows, allowed: cfg.TargetAllowed, allowedOnDecode: cfg.TargetAllowed}
	if c.maxRows == 0 {
		c.maxRows = DefaultMaxRows
	}
	return c, nil
}

// envelope is a message body. Field order is fixed, so equal input always
// encodes to equal bytes.
type envelope struct {
	V         int    `json:"v"`
	DB        string `json:"db"`
	Table     string `json:"table"`
	Token     string `json:"token"`
	FirstLSN  uint64 `json:"firstLsn"`
	LastLSN   uint64 `json:"lastLsn"`
	BatchRows int    `json:"batchRows"`
	// Chunk is "index/count", zero-padded so every chunk of a batch has the
	// same envelope size and packing is exact.
	Chunk string            `json:"chunk"`
	Rows  []json.RawMessage `json:"rows"`
}

type row struct {
	Vals map[string]json.RawMessage `json:"vals"`
	Ver  uint64                     `json:"ver"`
	Del  bool                       `json:"del"`
	Op   string                     `json:"op"`
	// TS is the event time; it only feeds the end-to-end lag metric.
	TS time.Time `json:"ts"`
}

func formatChunk(index, count int) string { return fmt.Sprintf("%06d/%06d", index, count) }

func parseChunk(s string) (index, count int, ok bool) {
	if !chunkRe.MatchString(s) {
		return 0, 0, false
	}
	index, _ = strconv.Atoi(s[:6])
	count, _ = strconv.Atoi(s[7:])
	return index, count, count >= 1 && index < count
}

// computeToken derives a chunk's insert_deduplication_token from the slot,
// the batch's LSN range and size, the chunk id and a hash of the chunk's
// rows. ":spill:" keeps it apart from live-batch tokens. Decode recomputes
// it: this detects corrupted or altered rows, but is not authentication.
func computeToken(slot string, env *envelope) string {
	h := sha256.New()
	for _, r := range env.Rows {
		h.Write(r)
		h.Write([]byte{'\n'})
	}
	return fmt.Sprintf("%s:%s.%s:spill:%d-%d:%d:%s:%s", slot, env.DB, env.Table,
		env.FirstLSN, env.LastLSN, env.BatchRows, env.Chunk, hex.EncodeToString(h.Sum(nil))[:16])
}

func validColumnName(name string) bool {
	return name != "" && len(name) <= maxColumnNameBytes && sqsSafe(name)
}

func encodeRow(batch *clickhouse.Batch, i int) (json.RawMessage, error) {
	a := batch.Actions[i]
	switch {
	case a.Type != 0 && a.Type != clickhouse.ActionInsert:
		return nil, notSpillable(ErrUnsupportedValue, "row %d: action type %d", i, a.Type)
	case (a.Database != "" && a.Database != batch.Database) || (a.Table != "" && a.Table != batch.Table):
		return nil, notSpillable(ErrUnmappedTarget, "row %d targets another table", i)
	case !allowedOperations[a.Operation]:
		return nil, notSpillable(ErrUnsupportedValue, "row %d: operation %q", i, a.Operation)
	case len(a.Values) > maxColumns:
		return nil, notSpillable(ErrUnsupportedValue, "row %d: %d columns", i, len(a.Values))
	}
	vals := make(map[string]any, len(a.Values))
	for col, v := range a.Values {
		if !validColumnName(col) {
			return nil, notSpillable(ErrUnsupportedValue, "row %d: invalid column name", i)
		}
		enc, err := encodeValue(v, 0)
		if err != nil {
			// Names the column and Go type, never the value.
			return nil, fmt.Errorf("%w: row %d column %q: %w", ErrNotSpillable, i, col, err)
		}
		vals[col] = enc
	}
	raw, err := json.Marshal(struct {
		Vals map[string]any `json:"vals"`
		Ver  uint64         `json:"ver"`
		Del  bool           `json:"del"`
		Op   string         `json:"op"`
		TS   time.Time      `json:"ts"`
	}{vals, a.Version, a.IsDelete, a.Operation, a.EventTime.UTC()})
	if err != nil {
		return nil, notSpillable(ErrUnsupportedValue, "row %d: %v", i, err)
	}
	return raw, nil
}

// Encode splits batch into messages within the size and row limits. An error
// wrapping ErrNotSpillable means the batch cannot be spilled unchanged; the
// caller keeps writing it to ClickHouse. Equal batches encode to equal messages.
func (c *Codec) Encode(batch *clickhouse.Batch) ([]OutMessage, error) {
	if batch == nil || len(batch.Actions) == 0 {
		return nil, errors.New("spill codec: empty batch")
	}
	if batch.Snapshot {
		return nil, notSpillable(ErrSnapshotBatch, "%s.%s", batch.Database, batch.Table)
	}
	if !c.allowed(batch.Database, batch.Table) {
		return nil, notSpillable(ErrUnmappedTarget, "%s.%s", batch.Database, batch.Table)
	}
	rows := make([]json.RawMessage, len(batch.Actions))
	for i := range batch.Actions {
		raw, err := encodeRow(batch, i)
		if err != nil {
			return nil, err
		}
		rows[i] = raw
	}
	base := envelope{V: SchemaVersion, DB: batch.Database, Table: batch.Table,
		FirstLSN: uint64(batch.FirstLSN), LastLSN: uint64(batch.LastLSN), BatchRows: len(rows)}

	// Every chunk of the batch has the same envelope size, so the packing is exact.
	empty := c.chunk(&base, nil, formatChunk(0, 0))
	emptyJSON, err := json.Marshal(&empty)
	if err != nil {
		return nil, fmt.Errorf("spill codec: marshal envelope: %w", err)
	}
	if len(empty.Token) > maxTokenBytes {
		return nil, notSpillable(ErrUnsupportedValue, "dedup token over %d bytes; target name too long", maxTokenBytes)
	}
	var ranges [][2]int
	for start := 0; start < len(rows); {
		size := len(emptyJSON) + len(rows[start])
		if size > c.maxBytes {
			return nil, notSpillable(ErrRowTooLarge, "row %d", start)
		}
		end := start + 1
		for end < len(rows) && end-start < c.maxRows && size+1+len(rows[end]) <= c.maxBytes {
			size += 1 + len(rows[end])
			end++
		}
		ranges = append(ranges, [2]int{start, end})
		start = end
	}
	if len(ranges) > maxChunks {
		return nil, notSpillable(ErrRowTooLarge, "batch needs %d messages", len(ranges))
	}

	msgs := make([]OutMessage, len(ranges))
	for i, r := range ranges {
		env := c.chunk(&base, rows[r[0]:r[1]], formatChunk(i, len(ranges)))
		body, err := json.Marshal(&env)
		if err != nil {
			return nil, fmt.Errorf("spill codec: marshal envelope: %w", err)
		}
		// Self-check: never send what a drainer would refuse.
		if _, err := c.Decode(body); err != nil || len(body) > c.maxBytes {
			return nil, notSpillable(ErrSelfCheck, "message %d: %v", i, err)
		}
		msgs[i] = OutMessage{ID: strconv.Itoa(i), Body: body}
	}
	return msgs, nil
}

func (c *Codec) chunk(base *envelope, rows []json.RawMessage, id string) envelope {
	env := *base
	env.Chunk = id
	env.Rows = rows
	if env.Rows == nil {
		env.Rows = []json.RawMessage{}
	}
	env.Token = computeToken(c.slot, &env)
	return env
}

// Decode parses and validates a received body. body is untrusted: every
// check runs before any of it is used, and errors never quote it.
func (c *Codec) Decode(body []byte) (*Decoded, error) {
	// The cap is the SQS maximum, not maxMessageBytes: lowering that setting
	// must not strand messages already queued.
	if len(body) == 0 || len(body) > config.SpillMaxMessageBytes {
		return nil, invalid("body size %d is not between 1 and %d bytes", len(body), config.SpillMaxMessageBytes)
	}
	var env envelope
	if err := strictUnmarshal(body, &env); err != nil {
		return nil, invalid("malformed envelope")
	}
	if env.V != SchemaVersion {
		return nil, invalid("unsupported schema version %d", env.V)
	}
	if env.DB == "" || env.Table == "" || !c.allowedOnDecode(env.DB, env.Table) {
		return nil, invalid("target table is not mapped in the configuration") // names not echoed
	}
	index, count, ok := parseChunk(env.Chunk)
	if !ok {
		return nil, invalid("invalid chunk id")
	}
	if len(env.Rows) == 0 || len(env.Rows) > c.maxRows || env.BatchRows < len(env.Rows) || env.FirstLSN > env.LastLSN {
		return nil, invalid("inconsistent row count or LSN range")
	}
	if len(env.Token) > maxTokenBytes || env.Token != computeToken(c.slot, &env) {
		return nil, invalid("token does not match the message")
	}

	actions := make([]clickhouse.Action, len(env.Rows))
	for i, raw := range env.Rows {
		a, err := decodeRow(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: row %d: %v", ErrInvalidMessage, i, err)
		}
		a.Database, a.Table = env.DB, env.Table
		actions[i] = a
	}
	return &Decoded{
		Batch: &clickhouse.Batch{
			Database:   env.DB,
			Table:      env.Table,
			Actions:    actions,
			ByteSize:   int64(len(body)),
			FirstLSN:   pq.LSN(env.FirstLSN),
			LastLSN:    pq.LSN(env.LastLSN),
			Reason:     ReplayReason,
			DedupToken: env.Token,
		},
		Token:      env.Token,
		ChunkIndex: index,
		ChunkCount: count,
	}, nil
}

func decodeRow(raw json.RawMessage) (clickhouse.Action, error) {
	var r row
	if err := strictUnmarshal(raw, &r); err != nil {
		return clickhouse.Action{}, errors.New("malformed row")
	}
	if r.Vals == nil || len(r.Vals) > maxColumns || !allowedOperations[r.Op] {
		return clickhouse.Action{}, errors.New("invalid values or operation")
	}
	vals := make(map[string]any, len(r.Vals))
	for col, rawVal := range r.Vals {
		if !validColumnName(col) {
			return clickhouse.Action{}, errors.New("invalid column name")
		}
		v, err := decodeValue(rawVal, 0)
		if err != nil {
			return clickhouse.Action{}, err
		}
		vals[col] = v
	}
	return clickhouse.Action{
		Type:      clickhouse.ActionInsert,
		Operation: r.Op,
		EventTime: r.TS.UTC(),
		Values:    vals,
		Version:   r.Ver,
		IsDelete:  r.Del,
	}, nil
}
