package spill

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/klauspost/compress/zstd"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
)

// SchemaVersion is the envelope version this codec writes and accepts.
const SchemaVersion = 1

const (
	// DefaultMaxDecodedBytes caps a decompressed message body.
	DefaultMaxDecodedBytes = 32 << 20
	// DefaultMaxRows caps the rows in one decoded message.
	DefaultMaxRows = 100_000

	// zstdBudgetFactor is the uncompressed size, as a multiple of the message
	// limit, packed into one chunk before its compressed size is checked.
	zstdBudgetFactor = 4

	maxColumns         = 1600 // PostgreSQL's column limit
	maxColumnNameBytes = 255
	maxChunks          = 999_999
	maxTokenBytes      = 1024
	maxSlotNameBytes   = 63 // PostgreSQL NAMEDATALEN - 1

	formatCompressed = 'z'
	formatPlain      = '{'

	// ReplayReason is the Batch.Reason of a batch decoded from the queue.
	ReplayReason = "drain"
)

var (
	// ErrNotSpillable wraps every reason a batch cannot be spilled. Such a
	// batch stays on the ClickHouse retry path, so no data is lost.
	ErrNotSpillable = errors.New("batch cannot be spilled")
	// ErrSnapshotBatch: snapshot batches are never spilled.
	ErrSnapshotBatch = errors.New("snapshot batches are never spilled")
	// ErrUnmappedTarget: the batch's target table is not mapped in the configuration.
	ErrUnmappedTarget = errors.New("target table is not mapped in the configuration")
	// ErrRowTooLarge: a single row does not fit in clickhouse.spill.maxMessageBytes.
	ErrRowTooLarge = errors.New("a single row does not fit in clickhouse.spill.maxMessageBytes")
	// ErrTooManyChunks: the batch would need more messages than a chunk id can number.
	ErrTooManyChunks = errors.New("batch needs too many messages")
	// ErrSelfCheck: an encoded message did not decode. Spilling it would
	// acknowledge WAL for data that could never be replayed.
	ErrSelfCheck = errors.New("encoded message failed to decode")

	// ErrInvalidMessage wraps every reason a received message is refused.
	// Its text never contains row data.
	ErrInvalidMessage = errors.New("invalid spill message")

	chunkRe = regexp.MustCompile(`^[0-9]{6}/[0-9]{6}$`)

	allowedOperations = map[string]struct{}{"": {}, "c": {}, "u": {}, "d": {}, "r": {}}
)

// NotSpillableReason returns a low-cardinality metric label for an Encode
// error, or "" when err is not one.
func NotSpillableReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrSnapshotBatch):
		return "snapshot"
	case errors.Is(err, ErrUnmappedTarget):
		return "unmapped_target"
	case errors.Is(err, ErrRowTooLarge):
		return "row_too_large"
	case errors.Is(err, ErrTooManyChunks):
		return "too_many_chunks"
	case errors.Is(err, ErrSelfCheck):
		return "self_check"
	case errors.Is(err, ErrUnsupportedValue):
		return "unsupported_type"
	default:
		return ""
	}
}

func notSpillable(reason error, format string, args ...any) error {
	if format == "" {
		return fmt.Errorf("%w: %w", ErrNotSpillable, reason)
	}
	return fmt.Errorf("%w: %w: %s", ErrNotSpillable, reason, fmt.Sprintf(format, args...))
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidMessage, fmt.Sprintf(format, args...))
}

// CodecConfig configures a Codec.
type CodecConfig struct {
	// SlotName is the replication slot. It is part of every dedup token, and a
	// message from another slot is refused.
	SlotName string
	// MaxMessageBytes caps every encoded body, after compression and base64.
	MaxMessageBytes int
	Compression     config.SpillCompression
	// TargetAllowed is the allowlist of target tables, checked on encode and
	// again on decode. Use config.ClickHouseConfig.SpillTargetAllowed.
	TargetAllowed func(database, table string) bool
	// MaxRows caps the rows in one decoded message. 0 means DefaultMaxRows.
	MaxRows int
	// MaxDecodedBytes caps a decompressed body. 0 means DefaultMaxDecodedBytes.
	MaxDecodedBytes int
}

// Codec turns a batch into queue messages and back. It is safe for concurrent use.
type Codec struct {
	slot       string
	maxBytes   int
	compress   bool
	allowed    func(database, table string) bool
	maxRows    int
	maxDecoded int
	zenc       *zstd.Encoder
	zdec       *zstd.Decoder
	// decompress is zdec.DecodeAll; tests replace it.
	decompress func(src, dst []byte) ([]byte, error)
}

// Decoded is one message decoded from the queue.
type Decoded struct {
	// Batch holds the message's rows. It carries no WAL sequences: the WAL
	// positions were acknowledged when the batch was spilled.
	Batch *clickhouse.Batch
	// Token is the insert_deduplication_token to write the batch with.
	Token      string
	ChunkIndex int
	ChunkCount int
}

// NewCodec validates cfg and creates a Codec.
func NewCodec(cfg CodecConfig) (*Codec, error) {
	var err error
	if cfg.SlotName == "" || len(cfg.SlotName) > maxSlotNameBytes {
		err = errors.Join(err, fmt.Errorf("spill codec: slot name must be 1 to %d bytes", maxSlotNameBytes))
	}
	if cfg.MaxMessageBytes < config.SpillMinMessageBytes || cfg.MaxMessageBytes > config.SpillMaxMessageBytes {
		err = errors.Join(err, fmt.Errorf("spill codec: max message bytes must be between %d and %d, got %d",
			config.SpillMinMessageBytes, config.SpillMaxMessageBytes, cfg.MaxMessageBytes))
	}
	switch cfg.Compression {
	case config.SpillCompressionZSTD, config.SpillCompressionNone:
	default:
		err = errors.Join(err, fmt.Errorf("spill codec: unknown compression %q", cfg.Compression))
	}
	if cfg.TargetAllowed == nil {
		err = errors.Join(err, errors.New("spill codec: a target allowlist is required"))
	}
	if cfg.MaxRows < 0 || cfg.MaxDecodedBytes < 0 {
		err = errors.Join(err, errors.New("spill codec: limits cannot be negative"))
	}
	if err != nil {
		return nil, err
	}

	c := &Codec{
		slot:       cfg.SlotName,
		maxBytes:   cfg.MaxMessageBytes,
		compress:   cfg.Compression == config.SpillCompressionZSTD,
		allowed:    cfg.TargetAllowed,
		maxRows:    cfg.MaxRows,
		maxDecoded: cfg.MaxDecodedBytes,
	}
	if c.maxRows == 0 {
		c.maxRows = DefaultMaxRows
	}
	if c.maxDecoded == 0 {
		c.maxDecoded = DefaultMaxDecodedBytes
	}
	if c.maxDecoded < config.SpillMaxMessageBytes {
		return nil, fmt.Errorf("spill codec: max decoded bytes must be at least %d", config.SpillMaxMessageBytes)
	}

	if c.zenc, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1)); err != nil {
		return nil, fmt.Errorf("spill codec: zstd encoder: %w", err)
	}
	// Every message is decoded, whatever this process compresses with, so
	// that changing clickhouse.spill.compression does not strand messages.
	c.zdec, err = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(c.maxDecoded)),
		zstd.WithDecoderMaxWindow(uint64(c.maxDecoded)),
	)
	if err != nil {
		_ = c.zenc.Close()
		return nil, fmt.Errorf("spill codec: zstd decoder: %w", err)
	}
	c.decompress = c.zdec.DecodeAll
	return c, nil
}

// safeDecompress decompresses untrusted input. A panic in the decompressor
// becomes an error, so one crafted message cannot take the process down.
func (c *Codec) safeDecompress(src []byte) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			out, err = nil, errors.New("decompressor panicked")
		}
	}()
	return c.decompress(src, nil)
}

// Close releases the compressor's resources.
func (c *Codec) Close() error {
	c.zdec.Close()
	return c.zenc.Close()
}

// envelope is the JSON body of a message. Field order is fixed, so equal
// input always encodes to equal bytes.
type envelope struct {
	V         int    `json:"v"`
	DB        string `json:"db"`
	Table     string `json:"table"`
	Token     string `json:"token"`
	FirstLSN  uint64 `json:"firstLsn"`
	LastLSN   uint64 `json:"lastLsn"`
	BatchRows int    `json:"batchRows"`
	// Chunk is "index/count", zero-padded so every chunk of a batch has
	// the same envelope size.
	Chunk string            `json:"chunk"`
	Rows  []json.RawMessage `json:"rows"`
}

type rowOut struct {
	Vals map[string]any `json:"vals"`
	Ver  uint64         `json:"ver"`
	Del  bool           `json:"del"`
	Op   string         `json:"op"`
	TS   any            `json:"ts"`
}

type rowIn struct {
	Vals map[string]json.RawMessage `json:"vals"`
	Ver  uint64                     `json:"ver"`
	Del  bool                       `json:"del"`
	Op   string                     `json:"op"`
	TS   json.RawMessage            `json:"ts"`
}

func formatChunk(index, count int) string {
	return fmt.Sprintf("%06d/%06d", index, count)
}

func parseChunk(s string) (index, count int, ok bool) {
	if !chunkRe.MatchString(s) {
		return 0, 0, false
	}
	index, _ = strconv.Atoi(s[:6])
	count, _ = strconv.Atoi(s[7:])
	return index, count, count >= 1 && index < count
}

// computeToken derives the insert_deduplication_token of a chunk from the
// slot, the batch's LSN range and size, the chunk id and a hash of the
// chunk's rows. The ":spill:" part keeps it apart from live-batch tokens,
// and the hash keeps two different chunks from sharing a token.
func computeToken(slot string, env *envelope) string {
	h := sha256.New()
	for _, r := range env.Rows {
		h.Write(r)
		h.Write([]byte{'\n'})
	}
	return fmt.Sprintf("%s:%s.%s:spill:%d-%d:%d:%s:%s",
		slot, env.DB, env.Table, env.FirstLSN, env.LastLSN, env.BatchRows, env.Chunk,
		hex.EncodeToString(h.Sum(nil))[:16])
}

func validColumnName(name string) bool {
	return name != "" && len(name) <= maxColumnNameBytes && sqsSafeString(name)
}

func (c *Codec) encodeRow(batch *clickhouse.Batch, i int) (json.RawMessage, error) {
	a := batch.Actions[i]
	if a.Type != 0 && a.Type != clickhouse.ActionInsert {
		return nil, notSpillable(ErrUnsupportedValue, "row %d: action type %d", i, a.Type)
	}
	if (a.Database != "" && a.Database != batch.Database) || (a.Table != "" && a.Table != batch.Table) {
		return nil, notSpillable(ErrUnmappedTarget, "row %d targets another table than its batch", i)
	}
	if _, ok := allowedOperations[a.Operation]; !ok {
		return nil, notSpillable(ErrUnsupportedValue, "row %d: operation %q", i, a.Operation)
	}
	if len(a.Values) > maxColumns {
		return nil, notSpillable(ErrUnsupportedValue, "row %d: %d columns", i, len(a.Values))
	}

	vals := make(map[string]any, len(a.Values))
	for col, v := range a.Values {
		if !validColumnName(col) {
			return nil, notSpillable(ErrUnsupportedValue, "row %d: invalid column name", i)
		}
		enc, err := encodeValue(v, 0)
		if err != nil {
			// The error names the Go type, never the value.
			return nil, fmt.Errorf("%w: row %d column %q: %w", ErrNotSpillable, i, col, err)
		}
		vals[col] = enc
	}
	ts, err := encodeValue(a.EventTime, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: row %d event time: %w", ErrNotSpillable, i, err)
	}
	raw, err := json.Marshal(rowOut{Vals: vals, Ver: a.Version, Del: a.IsDelete, Op: a.Operation, TS: ts})
	if err != nil {
		return nil, fmt.Errorf("%w: row %d: %w: marshal: %v", ErrNotSpillable, i, ErrUnsupportedValue, err)
	}
	return raw, nil
}

// Encode splits batch into messages that each fit in the size limit. It
// returns an error wrapping ErrNotSpillable when the batch cannot be spilled
// without changing it; the caller then keeps writing it to ClickHouse.
// Equal batches always encode to equal messages.
func (c *Codec) Encode(batch *clickhouse.Batch) ([]OutMessage, error) {
	if batch == nil || len(batch.Actions) == 0 {
		return nil, errors.New("spill codec: empty batch")
	}
	if batch.Snapshot {
		return nil, notSpillable(ErrSnapshotBatch, "")
	}
	if batch.Database == "" || batch.Table == "" || !c.allowed(batch.Database, batch.Table) {
		return nil, notSpillable(ErrUnmappedTarget, "%s.%s", batch.Database, batch.Table)
	}

	rows := make([]json.RawMessage, len(batch.Actions))
	for i := range batch.Actions {
		raw, err := c.encodeRow(batch, i)
		if err != nil {
			return nil, err
		}
		rows[i] = raw
	}

	base := envelope{
		V:         SchemaVersion,
		DB:        batch.Database,
		Table:     batch.Table,
		FirstLSN:  uint64(batch.FirstLSN),
		LastLSN:   uint64(batch.LastLSN),
		BatchRows: len(rows),
	}

	ranges, err := c.partition(&base, rows)
	if err != nil {
		return nil, err
	}
	for {
		msgs, over, err := c.build(&base, rows, ranges)
		if err != nil {
			return nil, err
		}
		if over < 0 {
			if err := c.selfCheck(msgs); err != nil {
				return nil, err
			}
			return msgs, nil
		}
		// A compressed chunk can grow by a few bytes once its real chunk id
		// replaces the provisional one: split it and number the chunks again.
		r := ranges[over]
		if r[1]-r[0] == 1 {
			return nil, notSpillable(ErrRowTooLarge, "row %d", r[0])
		}
		mid := r[0] + (r[1]-r[0])/2
		ranges = append(ranges[:over], append([][2]int{{r[0], mid}, {mid, r[1]}}, ranges[over+1:]...)...)
	}
}

// selfCheck decodes every message with the same rules a drainer applies. The
// batch is acknowledged once spilled, so a message that would be refused on
// replay must never be sent.
func (c *Codec) selfCheck(msgs []OutMessage) error {
	for i, m := range msgs {
		if _, err := c.Decode(m.Body); err != nil {
			return notSpillable(ErrSelfCheck, "message %d: %v", i, err)
		}
	}
	return nil
}

// chunkEnvelope returns the envelope of rows[r[0]:r[1]] with its chunk id and token.
func (c *Codec) chunkEnvelope(base *envelope, rows []json.RawMessage, r [2]int, chunk string) envelope {
	env := *base
	env.Chunk = chunk
	env.Rows = rows[r[0]:r[1]]
	env.Token = computeToken(c.slot, &env)
	return env
}

func (c *Codec) body(env *envelope) ([]byte, error) {
	js, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("spill codec: marshal envelope: %w", err)
	}
	if !c.compress {
		return js, nil
	}
	compressed := c.zenc.EncodeAll(js, nil)
	out := make([]byte, 1+base64.StdEncoding.EncodedLen(len(compressed)))
	out[0] = formatCompressed
	base64.StdEncoding.Encode(out[1:], compressed)
	return out, nil
}

// partition splits rows into chunk ranges [start, end). Without compression
// sizes add up, so the packing is exact. With compression, rows are packed by
// uncompressed size and each chunk is halved until its compressed body fits.
func (c *Codec) partition(base *envelope, rows []json.RawMessage) ([][2]int, error) {
	provisional := formatChunk(0, 0)
	empty := c.chunkEnvelope(base, rows, [2]int{0, 0}, provisional)
	emptyJSON, err := json.Marshal(&empty)
	if err != nil {
		return nil, fmt.Errorf("spill codec: marshal envelope: %w", err)
	}
	overhead := len(emptyJSON)

	budget := c.maxBytes
	if c.compress {
		budget = min(zstdBudgetFactor*c.maxBytes, c.maxDecoded)
	}

	var ranges [][2]int
	for start := 0; start < len(rows); {
		size := overhead + len(rows[start])
		if size > budget && (!c.compress || size > c.maxDecoded) {
			return nil, notSpillable(ErrRowTooLarge, "row %d", start)
		}
		end := start + 1
		for end < len(rows) && end-start < c.maxRows && size+1+len(rows[end]) <= budget {
			size += 1 + len(rows[end])
			end++
		}
		ranges = append(ranges, [2]int{start, end})
		start = end
	}
	if !c.compress {
		return ranges, nil
	}

	var fitted [][2]int
	var fit func(r [2]int) error
	fit = func(r [2]int) error {
		env := c.chunkEnvelope(base, rows, r, provisional)
		b, err := c.body(&env)
		if err != nil {
			return err
		}
		if len(b) <= c.maxBytes {
			fitted = append(fitted, r)
			return nil
		}
		if r[1]-r[0] == 1 {
			return notSpillable(ErrRowTooLarge, "row %d", r[0])
		}
		mid := r[0] + (r[1]-r[0])/2
		if err := fit([2]int{r[0], mid}); err != nil {
			return err
		}
		return fit([2]int{mid, r[1]})
	}
	for _, r := range ranges {
		if err := fit(r); err != nil {
			return nil, err
		}
	}
	return fitted, nil
}

// build encodes every chunk with its final id. over is the index of the first
// chunk over the limit, or -1.
func (c *Codec) build(base *envelope, rows []json.RawMessage, ranges [][2]int) ([]OutMessage, int, error) {
	if len(ranges) > maxChunks {
		return nil, -1, notSpillable(ErrTooManyChunks, "%d messages", len(ranges))
	}
	msgs := make([]OutMessage, len(ranges))
	for i, r := range ranges {
		env := c.chunkEnvelope(base, rows, r, formatChunk(i, len(ranges)))
		if len(env.Token) > maxTokenBytes {
			return nil, -1, notSpillable(ErrUnsupportedValue, "dedup token of %d bytes is over %d; database or table name too long", len(env.Token), maxTokenBytes)
		}
		b, err := c.body(&env)
		if err != nil {
			return nil, -1, err
		}
		if len(b) > c.maxBytes {
			return nil, i, nil
		}
		msgs[i] = OutMessage{ID: strconv.Itoa(i), Body: b}
	}
	return msgs, -1, nil
}

// Decode parses and validates a received message body. body is untrusted:
// every check runs before any of it is used, and errors never quote it.
func (c *Codec) Decode(body []byte) (*Decoded, error) {
	if len(body) == 0 {
		return nil, invalid("empty body")
	}
	// The cap is the SQS maximum, not this process's maxMessageBytes:
	// lowering that setting must not strand messages already queued.
	if len(body) > config.SpillMaxMessageBytes {
		return nil, invalid("body of %d bytes is over the %d-byte limit", len(body), config.SpillMaxMessageBytes)
	}

	var js []byte
	switch body[0] {
	case formatPlain:
		js = body
	case formatCompressed:
		compressed, err := base64.StdEncoding.DecodeString(string(body[1:]))
		if err != nil {
			return nil, invalid("invalid base64")
		}
		js, err = c.safeDecompress(compressed)
		if err != nil {
			return nil, invalid("cannot decompress body (corrupt, or over the %d-byte decoded limit)", c.maxDecoded)
		}
		if len(js) > c.maxDecoded {
			return nil, invalid("decoded body is over the %d-byte limit", c.maxDecoded)
		}
	default:
		return nil, invalid("unknown body format")
	}

	var env envelope
	if err := strictUnmarshal(js, &env); err != nil {
		return nil, invalid("malformed envelope")
	}
	if env.V != SchemaVersion {
		return nil, invalid("unsupported schema version %d", env.V)
	}
	if env.DB == "" || env.Table == "" || !c.allowed(env.DB, env.Table) {
		// The names come from the message: do not echo them.
		return nil, invalid("target table is not mapped in the configuration")
	}
	index, count, ok := parseChunk(env.Chunk)
	if !ok {
		return nil, invalid("invalid chunk id")
	}
	if len(env.Rows) == 0 || len(env.Rows) > c.maxRows {
		return nil, invalid("row count %d is not between 1 and %d", len(env.Rows), c.maxRows)
	}
	if env.BatchRows < len(env.Rows) || env.FirstLSN > env.LastLSN {
		return nil, invalid("inconsistent batch header")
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
			Database: env.DB,
			Table:    env.Table,
			Actions:  actions,
			ByteSize: int64(len(js)),
			FirstLSN: pq.LSN(env.FirstLSN),
			LastLSN:  pq.LSN(env.LastLSN),
			Reason:   ReplayReason,
		},
		Token:      env.Token,
		ChunkIndex: index,
		ChunkCount: count,
	}, nil
}

func decodeRow(raw json.RawMessage) (clickhouse.Action, error) {
	var r rowIn
	if err := strictUnmarshal(raw, &r); err != nil {
		return clickhouse.Action{}, errors.New("malformed row")
	}
	if r.Vals == nil {
		return clickhouse.Action{}, errors.New("row has no values")
	}
	if len(r.Vals) > maxColumns {
		return clickhouse.Action{}, errors.New("too many columns")
	}
	if _, ok := allowedOperations[r.Op]; !ok {
		return clickhouse.Action{}, errors.New("unknown operation")
	}
	ts, err := decodeValue(r.TS, 0)
	if err != nil {
		return clickhouse.Action{}, fmt.Errorf("event time: %w", err)
	}
	eventTime, ok := ts.(time.Time)
	if !ok {
		return clickhouse.Action{}, errors.New("event time is not a time")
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
		EventTime: eventTime,
		Values:    vals,
		Version:   r.Ver,
		IsDelete:  r.Del,
	}, nil
}
