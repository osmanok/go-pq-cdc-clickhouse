package spill

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testSlot  = "slot_1"
	testDB    = "analytics"
	testTable = "users"
)

func allowAnalytics(db, table string) bool { return db == testDB && table != "" }

func newTestCodec(t *testing.T, maxBytes int) *Codec {
	t.Helper()
	c, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: maxBytes, TargetAllowed: allowAnalytics})
	require.NoError(t, err)
	return c
}

func testAction(id int64, payload string) clickhouse.Action {
	return clickhouse.Action{
		Type:      clickhouse.ActionInsert,
		Database:  testDB,
		Table:     testTable,
		Operation: "u",
		EventTime: time.Date(2024, 5, 1, 12, 0, 0, int(id)*1000, time.UTC),
		Values: map[string]any{
			"id":      id,
			"payload": payload,
			"balance": mustNumeric("1234.50"),
		},
		Version:  uint64(1000 + id),
		IsDelete: id%3 == 0,
	}
}

func testBatch(actions ...clickhouse.Action) *clickhouse.Batch {
	return &clickhouse.Batch{
		Database: testDB,
		Table:    testTable,
		Actions:  actions,
		Seqs:     []uint64{1, 2, 3},
		FirstLSN: pq.LSN(1001),
		LastLSN:  pq.LSN(1000 + uint64(len(actions))),
		Reason:   "size",
	}
}

func decodeAll(t *testing.T, c *Codec, msgs []OutMessage) []clickhouse.Action {
	t.Helper()
	var out []clickhouse.Action
	for _, m := range msgs {
		d, err := c.Decode(m.Body)
		require.NoError(t, err)
		out = append(out, d.Batch.Actions...)
	}
	return out
}

func assertActionsEqual(t *testing.T, want, got []clickhouse.Action) {
	t.Helper()
	require.Len(t, got, len(want))
	for i := range want {
		w, g := want[i], got[i]
		assert.Equal(t, clickhouse.ActionInsert, g.Type)
		assert.Equal(t, w.Database, g.Database)
		assert.Equal(t, w.Table, g.Table)
		assert.Equal(t, w.Operation, g.Operation)
		assert.Equal(t, w.Version, g.Version)
		assert.Equal(t, w.IsDelete, g.IsDelete)
		assert.True(t, w.EventTime.Equal(g.EventTime))
		require.Len(t, g.Values, len(w.Values))
		for k, v := range w.Values {
			assertSameValue(t, v, g.Values[k])
		}
	}
}

func TestNewCodec_Validation(t *testing.T) {
	base := CodecConfig{SlotName: testSlot, MaxMessageBytes: 4096, TargetAllowed: allowAnalytics}
	_, err := NewCodec(base)
	require.NoError(t, err)

	for name, mutate := range map[string]func(c *CodecConfig){
		"empty slot":                  func(c *CodecConfig) { c.SlotName = "" },
		"slot over 63 bytes":          func(c *CodecConfig) { c.SlotName = strings.Repeat("s", 64) },
		"limit below the SQS minimum": func(c *CodecConfig) { c.MaxMessageBytes = 1023 },
		"limit above the SQS maximum": func(c *CodecConfig) { c.MaxMessageBytes = 1024*1024 + 1 },
		"no allowlist":                func(c *CodecConfig) { c.TargetAllowed = nil },
		"negative row limit":          func(c *CodecConfig) { c.MaxRows = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			mutate(&cfg)
			_, err := NewCodec(cfg)
			assert.Error(t, err)
		})
	}
}

func TestCodec_RoundTrip(t *testing.T) {
	c := newTestCodec(t, 256*1024)
	actions := []clickhouse.Action{testAction(1, "first"), testAction(2, "ğüş 🚀"), testAction(3, "")}
	actions[1].Values["tags"] = []any{"a", nil}
	actions[2].Operation = "d"
	actions[2].Type = 0 // custom mappers may leave Type unset
	batch := testBatch(actions...)

	msgs, err := c.Encode(batch)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, "0", msgs[0].ID)
	assert.Equal(t, byte('{'), msgs[0].Body[0])

	d, err := c.Decode(msgs[0].Body)
	require.NoError(t, err)
	assert.Equal(t, 0, d.ChunkIndex)
	assert.Equal(t, 1, d.ChunkCount)
	assert.True(t, strings.HasPrefix(d.Token, "slot_1:analytics.users:spill:1001-1003:3:"), d.Token)
	assert.Equal(t, testDB, d.Batch.Database)
	assert.Equal(t, testTable, d.Batch.Table)
	assert.Equal(t, batch.FirstLSN, d.Batch.FirstLSN)
	assert.Equal(t, batch.LastLSN, d.Batch.LastLSN)
	assert.Equal(t, d.Token, d.Batch.DedupToken, "replay writes with the stored token")
	assert.Empty(t, d.Batch.Seqs, "replayed batches carry no WAL sequences")
	assert.Equal(t, ReplayReason, d.Batch.Reason)
	assert.Positive(t, d.Batch.ByteSize)
	assertActionsEqual(t, actions, d.Batch.Actions)
}

// Every supported type must survive the real path, envelope and token included.
func TestCodec_TypeTableThroughMessages(t *testing.T) {
	c := newTestCodec(t, config.SpillMaxMessageBytes)
	cases := valueCases()
	a := testAction(1, "x")
	a.Values = map[string]any{}
	for i, tc := range cases {
		a.Values[fmt.Sprintf("c%03d", i)] = tc.value
	}
	msgs, err := c.Encode(testBatch(a))
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	got := decodeAll(t, c, msgs)[0].Values
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col := fmt.Sprintf("c%03d", i)
			require.Contains(t, got, col)
			assertSameValue(t, tc.value, got[col])
		})
	}
}

func TestCodec_EncodeIsDeterministic(t *testing.T) {
	c := newTestCodec(t, 2048)
	var actions []clickhouse.Action
	for i := range 20 {
		actions = append(actions, testAction(int64(i+1), strings.Repeat("p", 200)))
	}
	first, err := c.Encode(testBatch(actions...))
	require.NoError(t, err)
	second, err := c.Encode(testBatch(actions...))
	require.NoError(t, err)
	require.Greater(t, len(first), 1)
	require.Len(t, second, len(first))

	tokens := map[string]bool{}
	for i := range first {
		assert.True(t, bytes.Equal(first[i].Body, second[i].Body), "chunk %d differs", i)
		d, err := c.Decode(first[i].Body)
		require.NoError(t, err)
		assert.Equal(t, i, d.ChunkIndex)
		assert.Equal(t, len(first), d.ChunkCount)
		assert.False(t, tokens[d.Token], "token reused across chunks")
		tokens[d.Token] = true
	}
}

func TestCodec_TokenDependsOnContentAndSlot(t *testing.T) {
	token := func(c *Codec, payload string) string {
		msgs, err := c.Encode(testBatch(testAction(1, payload)))
		require.NoError(t, err)
		d, err := c.Decode(msgs[0].Body)
		require.NoError(t, err)
		return d.Token
	}
	c := newTestCodec(t, 64*1024)
	other, err := NewCodec(CodecConfig{SlotName: "slot_2", MaxMessageBytes: 64 * 1024, TargetAllowed: allowAnalytics})
	require.NoError(t, err)

	assert.NotEqual(t, token(c, "x"), token(c, "y"), "same LSN range, different rows")
	assert.NotEqual(t, token(c, "x"), token(other, "x"), "different slot")
	assert.Contains(t, token(c, "x"), ":spill:", "kept apart from live tokens")
}

// bodySize is the size of the single message the actions encode to.
func bodySize(t *testing.T, actions ...clickhouse.Action) int {
	t.Helper()
	msgs, err := newTestCodec(t, config.SpillMaxMessageBytes).Encode(testBatch(actions...))
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	return len(msgs[0].Body)
}

func TestCodec_SplitBoundaries(t *testing.T) {
	row1 := testAction(1, strings.Repeat("a", 1500))
	row2 := testAction(2, strings.Repeat("b", 1500))

	t.Run("one row exactly at the limit", func(t *testing.T) {
		size := bodySize(t, row1)
		msgs, err := newTestCodec(t, size).Encode(testBatch(row1))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.Len(t, msgs[0].Body, size)
	})
	t.Run("one row a byte over the limit", func(t *testing.T) {
		size := bodySize(t, row1)
		_, err := newTestCodec(t, size-1).Encode(testBatch(row1))
		assert.ErrorIs(t, err, ErrRowTooLarge)
		assert.ErrorIs(t, err, ErrNotSpillable)
	})
	t.Run("two rows exactly at the limit stay together", func(t *testing.T) {
		size := bodySize(t, row1, row2)
		msgs, err := newTestCodec(t, size).Encode(testBatch(row1, row2))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.Len(t, msgs[0].Body, size)
	})
	t.Run("two rows a byte over the limit split", func(t *testing.T) {
		size := bodySize(t, row1, row2)
		c := newTestCodec(t, size-1)
		msgs, err := c.Encode(testBatch(row1, row2))
		require.NoError(t, err)
		require.Len(t, msgs, 2)
		for _, m := range msgs {
			assert.LessOrEqual(t, len(m.Body), size-1)
		}
		assertActionsEqual(t, []clickhouse.Action{row1, row2}, decodeAll(t, c, msgs))
	})
	t.Run("one large row fails the whole batch", func(t *testing.T) {
		_, err := newTestCodec(t, 2048).Encode(testBatch(testAction(1, "s"), testAction(2, strings.Repeat("x", 4096))))
		assert.ErrorIs(t, err, ErrRowTooLarge)
	})
}

func TestCodec_ManyRowsFitAndKeepOrder(t *testing.T) {
	const limit = 4096
	c := newTestCodec(t, limit)
	var actions []clickhouse.Action
	for i := range 300 {
		actions = append(actions, testAction(int64(i+1), strings.Repeat("r", 64+i%200)))
	}
	msgs, err := c.Encode(testBatch(actions...))
	require.NoError(t, err)
	require.Greater(t, len(msgs), 5)
	for _, m := range msgs {
		assert.LessOrEqual(t, len(m.Body), limit)
	}
	assertActionsEqual(t, actions, decodeAll(t, c, msgs))
}

func TestCodec_ChunksRespectMaxRows(t *testing.T) {
	c, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: 64 * 1024, TargetAllowed: allowAnalytics, MaxRows: 2})
	require.NoError(t, err)
	var actions []clickhouse.Action
	for i := range 5 {
		actions = append(actions, testAction(int64(i+1), "x"))
	}
	msgs, err := c.Encode(testBatch(actions...))
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	assertActionsEqual(t, actions, decodeAll(t, c, msgs))
}

func TestCodec_EncodeRejectsNotSpillable(t *testing.T) {
	c := newTestCodec(t, 64*1024)
	tests := map[string]struct {
		batch func() *clickhouse.Batch
		err   error
	}{
		"snapshot batch": {func() *clickhouse.Batch {
			b := testBatch(testAction(1, "x"))
			b.Snapshot = true
			return b
		}, ErrSnapshotBatch},
		"unmapped database": {func() *clickhouse.Batch {
			b := testBatch(testAction(1, "x"))
			b.Database = "system"
			return b
		}, ErrUnmappedTarget},
		"row for another table": {func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Table = "orders"
			return testBatch(a)
		}, ErrUnmappedTarget},
		"unsupported value": {func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Values["v"] = int16(1)
			return testBatch(a)
		}, ErrUnsupportedValue},
		"unsupported operation": {func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Operation = "custom"
			return testBatch(a)
		}, ErrUnsupportedValue},
		"truncate action": {func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Type = clickhouse.ActionTruncate
			return testBatch(a)
		}, ErrUnsupportedValue},
		"invalid column name": {func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Values["bad\xff"] = int64(1)
			return testBatch(a)
		}, ErrUnsupportedValue},
		"token too long": {func() *clickhouse.Batch {
			long := strings.Repeat("t", maxTokenBytes)
			a := testAction(1, "x")
			a.Table = long
			b := testBatch(a)
			b.Table = long
			return b
		}, ErrUnsupportedValue},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := c.Encode(tt.batch())
			require.Error(t, err)
			assert.ErrorIs(t, err, tt.err)
			assert.ErrorIs(t, err, ErrNotSpillable)
		})
	}
	_, err := c.Encode(nil)
	assert.Error(t, err)
}

func TestCodec_EncodeSelfCheck(t *testing.T) {
	c := newTestCodec(t, 64*1024)
	c.allowedOnDecode = func(string, string) bool { return false }
	_, err := c.Encode(testBatch(testAction(1, "x")))
	assert.ErrorIs(t, err, ErrSelfCheck)
	assert.ErrorIs(t, err, ErrNotSpillable)
}

// craftBody builds a message with a correct token, to reach the checks after it.
func craftBody(t *testing.T, version int, db, table string, rows []string) []byte {
	t.Helper()
	raw := make([]json.RawMessage, len(rows))
	for i, r := range rows {
		raw[i] = json.RawMessage(r)
	}
	env := envelope{V: version, DB: db, Table: table, FirstLSN: 1, LastLSN: 2, BatchRows: len(rows), Chunk: formatChunk(0, 1), Rows: raw}
	env.Token = computeToken(testSlot, &env)
	body, err := json.Marshal(env)
	require.NoError(t, err)
	return body
}

const validRow = `{"vals":{"id":["i64","1"]},"ver":5,"del":false,"op":"c","ts":"2024-01-01T00:00:00Z"}`

func TestCodec_DecodeCraftedValidBody(t *testing.T) {
	d, err := newTestCodec(t, 64*1024).Decode(craftBody(t, 1, testDB, testTable, []string{validRow}))
	require.NoError(t, err)
	assert.Equal(t, int64(1), d.Batch.Actions[0].Values["id"])
}

func TestCodec_DecodeMalicious(t *testing.T) {
	c := newTestCodec(t, 64*1024)
	valid := craftBody(t, 1, testDB, testTable, []string{validRow})
	row := func(old, new string) []byte {
		return craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, old, new, 1)})
	}

	for name, body := range map[string][]byte{
		"empty body":                    nil,
		"over the SQS size limit":       append([]byte("{"), bytes.Repeat([]byte(" "), config.SpillMaxMessageBytes)...),
		"not JSON":                      []byte("z{}"),
		"truncated JSON":                []byte(`{"v":1,`),
		"trailing data":                 append(append([]byte{}, valid...), []byte(` {}`)...),
		"unknown envelope field":        bytes.Replace(valid, []byte(`{"v":1,`), []byte(`{"v":1,"admin":true,`), 1),
		"wrong schema version":          craftBody(t, 2, testDB, testTable, []string{validRow}),
		"unmapped database":             craftBody(t, 1, "system", testTable, []string{validRow}),
		"empty table":                   craftBody(t, 1, testDB, "", []string{validRow}),
		"no rows":                       craftBody(t, 1, testDB, testTable, nil),
		"token does not match the rows": bytes.Replace(valid, []byte(`["i64","1"]`), []byte(`["i64","2"]`), 1),
		"unknown row field":             row(`"ver":5`, `"ver":5,"sql":"DROP"`),
		"bad value tag":                 row(`["i64","1"]`, `["evil","1"]`),
		"unknown operation":             row(`"op":"c"`, `"op":"x{label=\"boom\"}"`),
		"bad event time":                row(`"2024-01-01T00:00:00Z"`, `"yesterday"`),
		"empty column name":             row(`"id":`, `"":`),
		"column name too long":          row(`"id":`, `"`+strings.Repeat("c", 300)+`":`),
		"values null":                   row(`{"id":["i64","1"]}`, `null`),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := c.Decode(body)
			assert.ErrorIs(t, err, ErrInvalidMessage)
		})
	}
}

func TestCodec_DecodeRowLimit(t *testing.T) {
	c, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: 64 * 1024, TargetAllowed: allowAnalytics, MaxRows: 2})
	require.NoError(t, err)
	_, err = c.Decode(craftBody(t, 1, testDB, testTable, []string{validRow, validRow}))
	require.NoError(t, err)
	_, err = c.Decode(craftBody(t, 1, testDB, testTable, []string{validRow, validRow, validRow}))
	assert.ErrorIs(t, err, ErrInvalidMessage)
}

// Lowering maxMessageBytes must not strand messages already queued.
func TestCodec_DecodeAcceptsMessagesFromAHigherLimit(t *testing.T) {
	msgs, err := newTestCodec(t, 64*1024).Encode(testBatch(testAction(1, strings.Repeat("v", 60*1024))))
	require.NoError(t, err)
	_, err = newTestCodec(t, 4096).Decode(msgs[0].Body)
	assert.NoError(t, err)
}

func TestCodec_DecodeRejectsMessageFromAnotherSlot(t *testing.T) {
	other, err := NewCodec(CodecConfig{SlotName: "other_slot", MaxMessageBytes: 64 * 1024, TargetAllowed: allowAnalytics})
	require.NoError(t, err)
	msgs, err := other.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)
	_, err = newTestCodec(t, 64*1024).Decode(msgs[0].Body)
	assert.ErrorIs(t, err, ErrInvalidMessage)
}

func TestCodec_DecodeErrorDoesNotLeakPayload(t *testing.T) {
	c := newTestCodec(t, 64*1024)
	const secret = "4111111111111111"
	for _, body := range [][]byte{
		craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `["i64","1"]`, `["i64","`+secret+`x"]`, 1)}),
		craftBody(t, 1, "db_"+secret, testTable, []string{validRow}),
		[]byte(`{"v":1,"db":"` + secret + `"`),
	} {
		_, err := c.Decode(body)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), secret)
	}
}

func TestCodec_ConcurrentUse(t *testing.T) {
	c := newTestCodec(t, 8*1024)
	batch := testBatch(testAction(1, strings.Repeat("q", 3000)), testAction(2, "x"))
	done := make(chan struct{})
	for range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			for range 20 {
				msgs, err := c.Encode(batch)
				if !assert.NoError(t, err) {
					return
				}
				for _, m := range msgs {
					_, err := c.Decode(m.Body)
					assert.NoError(t, err)
				}
			}
		}()
	}
	for range 8 {
		<-done
	}
}
