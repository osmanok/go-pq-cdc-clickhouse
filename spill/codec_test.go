package spill

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/klauspost/compress/zstd"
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

func allowAnalytics(db, _ string) bool { return db == testDB }

func newTestCodec(t *testing.T, compression config.SpillCompression, maxBytes int) *Codec {
	t.Helper()
	c, err := NewCodec(CodecConfig{
		SlotName:        testSlot,
		MaxMessageBytes: maxBytes,
		Compression:     compression,
		TargetAllowed:   allowAnalytics,
	})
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
			"balance": mustNumericNoT("1234.50"),
		},
		Version:  uint64(1000 + id),
		IsDelete: id%3 == 0,
	}
}

func mustNumericNoT(s string) pgtype.Numeric {
	var n pgtype.Numeric
	if err := n.Scan(s); err != nil {
		panic(err)
	}
	return n
}

func testBatch(actions ...clickhouse.Action) *clickhouse.Batch {
	return &clickhouse.Batch{
		Database: testDB,
		Table:    testTable,
		Actions:  actions,
		Seqs:     []uint64{1, 2, 3},
		ByteSize: 100,
		FirstLSN: pq.LSN(1001),
		LastLSN:  pq.LSN(1000 + uint64(len(actions))),
		Reason:   "size",
	}
}

func decodeAll(t *testing.T, c *Codec, msgs []OutMessage) []*Decoded {
	t.Helper()
	out := make([]*Decoded, 0, len(msgs))
	for _, m := range msgs {
		d, err := c.Decode(m.Body)
		require.NoError(t, err)
		out = append(out, d)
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
		assertSameValue(t, w.EventTime, g.EventTime)
		require.Len(t, g.Values, len(w.Values))
		for k, v := range w.Values {
			assertSameValue(t, v, g.Values[k])
		}
	}
}

func TestNewCodec_Validation(t *testing.T) {
	base := CodecConfig{SlotName: testSlot, MaxMessageBytes: 4096, Compression: config.SpillCompressionNone, TargetAllowed: allowAnalytics}

	_, err := NewCodec(base)
	require.NoError(t, err)

	for name, mutate := range map[string]func(c *CodecConfig){
		"empty slot":              func(c *CodecConfig) { c.SlotName = "" },
		"limit below SQS minimum": func(c *CodecConfig) { c.MaxMessageBytes = 1023 },
		"limit above SQS maximum": func(c *CodecConfig) { c.MaxMessageBytes = 1024*1024 + 1 },
		"unknown compression":     func(c *CodecConfig) { c.Compression = "gzip" },
		"no allowlist":            func(c *CodecConfig) { c.TargetAllowed = nil },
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
	for _, compression := range []config.SpillCompression{config.SpillCompressionNone, config.SpillCompressionZSTD} {
		t.Run(string(compression), func(t *testing.T) {
			c := newTestCodec(t, compression, 256*1024)
			actions := []clickhouse.Action{
				testAction(1, "first"),
				testAction(2, "ğüş 🚀"),
				testAction(3, ""),
			}
			actions[1].Values["tags"] = []any{"a", nil, int32(7)}
			actions[2].Values["deleted_at"] = nil
			actions[2].Operation = "d"
			batch := testBatch(actions...)

			msgs, err := c.Encode(batch)
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			assert.Equal(t, "0", msgs[0].ID)
			if compression == config.SpillCompressionZSTD {
				assert.Equal(t, byte('z'), msgs[0].Body[0])
			} else {
				assert.Equal(t, byte('{'), msgs[0].Body[0])
			}

			d, err := c.Decode(msgs[0].Body)
			require.NoError(t, err)
			assert.Equal(t, 0, d.ChunkIndex)
			assert.Equal(t, 1, d.ChunkCount)
			assert.NotEmpty(t, d.Token)
			assert.Equal(t, testDB, d.Batch.Database)
			assert.Equal(t, testTable, d.Batch.Table)
			assert.Equal(t, batch.FirstLSN, d.Batch.FirstLSN)
			assert.Equal(t, batch.LastLSN, d.Batch.LastLSN)
			assert.Empty(t, d.Batch.Seqs, "replayed batches carry no WAL sequences")
			assert.False(t, d.Batch.Snapshot)
			assert.Equal(t, "drain", d.Batch.Reason)
			assert.Positive(t, d.Batch.ByteSize)
			assertActionsEqual(t, actions, d.Batch.Actions)
		})
	}
}

func TestCodec_ActionWithoutTypeIsInsert(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)
	a := testAction(1, "x")
	a.Type = 0
	msgs, err := c.Encode(testBatch(a))
	require.NoError(t, err)
	d, err := c.Decode(msgs[0].Body)
	require.NoError(t, err)
	assert.Equal(t, clickhouse.ActionInsert, d.Batch.Actions[0].Type)
}

func TestCodec_EncodeIsDeterministic(t *testing.T) {
	for _, compression := range []config.SpillCompression{config.SpillCompressionNone, config.SpillCompressionZSTD} {
		t.Run(string(compression), func(t *testing.T) {
			c := newTestCodec(t, compression, 2048)
			var actions []clickhouse.Action
			for i := range 20 {
				actions = append(actions, testAction(int64(i+1), strings.Repeat("p", 200)))
			}

			first, err := c.Encode(testBatch(actions...))
			require.NoError(t, err)
			second, err := c.Encode(testBatch(actions...))
			require.NoError(t, err)
			require.Greater(t, len(first), 1, "the test needs several chunks")
			require.Len(t, second, len(first))
			for i := range first {
				assert.True(t, bytes.Equal(first[i].Body, second[i].Body), "chunk %d differs", i)
			}

			tokens := map[string]bool{}
			for i, d := range decodeAll(t, c, first) {
				assert.Equal(t, i, d.ChunkIndex)
				assert.Equal(t, len(first), d.ChunkCount)
				assert.True(t, strings.HasPrefix(d.Token, "slot_1:analytics.users:spill:1001-1020:20:"), d.Token)
				assert.False(t, tokens[d.Token], "token reused across chunks")
				tokens[d.Token] = true
			}
		})
	}
}

func TestCodec_TokenDependsOnContent(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)

	a, err := c.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)
	b, err := c.Encode(testBatch(testAction(1, "y")))
	require.NoError(t, err)

	da, err := c.Decode(a[0].Body)
	require.NoError(t, err)
	db, err := c.Decode(b[0].Body)
	require.NoError(t, err)
	assert.NotEqual(t, da.Token, db.Token, "same LSN range, different rows must not share a token")

	other, err := NewCodec(CodecConfig{SlotName: "slot_2", MaxMessageBytes: 64 * 1024, Compression: config.SpillCompressionNone, TargetAllowed: allowAnalytics})
	require.NoError(t, err)
	o, err := other.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)
	do, err := other.Decode(o[0].Body)
	require.NoError(t, err)
	assert.NotEqual(t, da.Token, do.Token, "token must include the slot name")
}

func TestCodec_TokenNeverCollidesWithLiveTokens(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)
	msgs, err := c.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)
	d, err := c.Decode(msgs[0].Body)
	require.NoError(t, err)
	// Live WAL batches use "<slot>:<db>.<table>:<first>-<last>:<rows>".
	assert.Contains(t, d.Token, ":spill:")
	assert.NotEqual(t, "slot_1:analytics.users:1001-1001:1", d.Token)
}

// bodySize returns the size of the single message a batch encodes to with no
// practical limit, for building exact boundary cases.
func bodySize(t *testing.T, actions ...clickhouse.Action) int {
	t.Helper()
	c := newTestCodec(t, config.SpillCompressionNone, config.SpillMaxMessageBytes)
	msgs, err := c.Encode(testBatch(actions...))
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	return len(msgs[0].Body)
}

func TestCodec_SplitBoundaries(t *testing.T) {
	row1 := testAction(1, strings.Repeat("a", 1500))
	row2 := testAction(2, strings.Repeat("b", 1500))

	t.Run("single row exactly at the limit", func(t *testing.T) {
		size := bodySize(t, row1)
		c := newTestCodec(t, config.SpillCompressionNone, size)
		msgs, err := c.Encode(testBatch(row1))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.Len(t, msgs[0].Body, size)
	})

	t.Run("single row one byte over the limit", func(t *testing.T) {
		size := bodySize(t, row1)
		c := newTestCodec(t, config.SpillCompressionNone, size-1)
		_, err := c.Encode(testBatch(row1))
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrRowTooLarge)
		assert.Equal(t, "row_too_large", NotSpillableReason(err))
	})

	t.Run("two rows exactly at the limit stay in one message", func(t *testing.T) {
		size := bodySize(t, row1, row2)
		c := newTestCodec(t, config.SpillCompressionNone, size)
		msgs, err := c.Encode(testBatch(row1, row2))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.Len(t, msgs[0].Body, size)
	})

	t.Run("two rows one byte over the limit split in two", func(t *testing.T) {
		size := bodySize(t, row1, row2)
		c := newTestCodec(t, config.SpillCompressionNone, size-1)
		msgs, err := c.Encode(testBatch(row1, row2))
		require.NoError(t, err)
		require.Len(t, msgs, 2)
		for _, m := range msgs {
			assert.LessOrEqual(t, len(m.Body), size-1)
		}
		var got []clickhouse.Action
		for _, d := range decodeAll(t, c, msgs) {
			got = append(got, d.Batch.Actions...)
		}
		assertActionsEqual(t, []clickhouse.Action{row1, row2}, got)
	})

	t.Run("a large row among small rows fails the whole batch", func(t *testing.T) {
		c := newTestCodec(t, config.SpillCompressionNone, 2048)
		_, err := c.Encode(testBatch(testAction(1, "s"), testAction(2, strings.Repeat("x", 4096)), testAction(3, "s")))
		assert.ErrorIs(t, err, ErrRowTooLarge)
	})
}

func TestCodec_ManyRowsAllChunksFitAndKeepOrder(t *testing.T) {
	for _, compression := range []config.SpillCompression{config.SpillCompressionNone, config.SpillCompressionZSTD} {
		t.Run(string(compression), func(t *testing.T) {
			const limit = 4096
			c := newTestCodec(t, compression, limit)
			var actions []clickhouse.Action
			for i := range 300 {
				actions = append(actions, testAction(int64(i+1), randomText(t, 64+i%200)))
			}
			msgs, err := c.Encode(testBatch(actions...))
			require.NoError(t, err)
			require.Greater(t, len(msgs), 5)

			var got []clickhouse.Action
			ids := map[string]bool{}
			for i, m := range msgs {
				assert.LessOrEqual(t, len(m.Body), limit, "chunk %d", i)
				assert.False(t, ids[m.ID], "duplicate message id")
				ids[m.ID] = true
			}
			for _, d := range decodeAll(t, c, msgs) {
				got = append(got, d.Batch.Actions...)
			}
			assertActionsEqual(t, actions, got)
		})
	}
}

func randomText(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return base64.RawStdEncoding.EncodeToString(b)[:n]
}

func TestCodec_ZSTDSplitsOnCompressedSize(t *testing.T) {
	const limit = 64 * 1024

	t.Run("compressible row larger than the limit fits", func(t *testing.T) {
		c := newTestCodec(t, config.SpillCompressionZSTD, limit)
		row := testAction(1, strings.Repeat("a", 4*limit))
		msgs, err := c.Encode(testBatch(row))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.LessOrEqual(t, len(msgs[0].Body), limit)
		d, err := c.Decode(msgs[0].Body)
		require.NoError(t, err)
		assertActionsEqual(t, []clickhouse.Action{row}, d.Batch.Actions)
	})

	t.Run("incompressible row larger than the limit is too large", func(t *testing.T) {
		c := newTestCodec(t, config.SpillCompressionZSTD, limit)
		_, err := c.Encode(testBatch(testAction(1, randomText(t, 2*limit))))
		assert.ErrorIs(t, err, ErrRowTooLarge)
	})

	t.Run("incompressible rows are split by compressed size", func(t *testing.T) {
		c := newTestCodec(t, config.SpillCompressionZSTD, limit)
		var actions []clickhouse.Action
		for i := range 40 {
			actions = append(actions, testAction(int64(i+1), randomText(t, 8*1024)))
		}
		msgs, err := c.Encode(testBatch(actions...))
		require.NoError(t, err)
		for _, m := range msgs {
			assert.LessOrEqual(t, len(m.Body), limit)
		}
		var got []clickhouse.Action
		for _, d := range decodeAll(t, c, msgs) {
			got = append(got, d.Batch.Actions...)
		}
		assertActionsEqual(t, actions, got)
	})
}

func TestCodec_EncodeRejectsNotSpillable(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)

	tests := []struct {
		name   string
		batch  func() *clickhouse.Batch
		err    error
		reason string
	}{
		{"snapshot batch", func() *clickhouse.Batch {
			b := testBatch(testAction(1, "x"))
			b.Snapshot = true
			return b
		}, ErrSnapshotBatch, "snapshot"},
		{"unmapped database", func() *clickhouse.Batch {
			b := testBatch(testAction(1, "x"))
			b.Database = "system"
			return b
		}, ErrUnmappedTarget, "unmapped_target"},
		{"unsupported value", func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Values["geo"] = pgtype.Point{Valid: true}
			return testBatch(a)
		}, ErrUnsupportedValue, "unsupported_type"},
		{"unsupported operation", func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Operation = "custom-op"
			return testBatch(a)
		}, ErrUnsupportedValue, "unsupported_type"},
		{"truncate action", func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Type = clickhouse.ActionTruncate
			return testBatch(a)
		}, ErrUnsupportedValue, "unsupported_type"},
		{"action for another table", func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Table = "orders"
			return testBatch(a)
		}, ErrUnmappedTarget, "unmapped_target"},
		{"invalid UTF-8 column name", func() *clickhouse.Batch {
			a := testAction(1, "x")
			a.Values["bad\xff"] = int64(1)
			return testBatch(a)
		}, ErrUnsupportedValue, "unsupported_type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.Encode(tt.batch())
			require.Error(t, err)
			assert.ErrorIs(t, err, tt.err)
			assert.ErrorIs(t, err, ErrNotSpillable)
			assert.Equal(t, tt.reason, NotSpillableReason(err))
		})
	}

	_, err := c.Encode(nil)
	assert.Error(t, err)
	_, err = c.Encode(&clickhouse.Batch{Database: testDB, Table: testTable})
	assert.Error(t, err)
}

func TestNotSpillableReason_OtherErrors(t *testing.T) {
	assert.Equal(t, "", NotSpillableReason(nil))
	assert.Equal(t, "", NotSpillableReason(fmt.Errorf("boom")))
}

// craftBody builds a plain-JSON message with a correct token for the given
// envelope fields and raw rows, so tests can reach the checks after the token.
func craftBody(t *testing.T, version int, db, table string, rows []string) []byte {
	t.Helper()
	raw := make([]json.RawMessage, len(rows))
	for i, r := range rows {
		raw[i] = json.RawMessage(r)
	}
	env := envelope{
		V:         version,
		DB:        db,
		Table:     table,
		FirstLSN:  1,
		LastLSN:   2,
		BatchRows: len(rows),
		Chunk:     formatChunk(0, 1),
		Rows:      raw,
	}
	env.Token = computeToken(testSlot, &env)
	body, err := json.Marshal(env)
	require.NoError(t, err)
	return body
}

const validRow = `{"vals":{"id":["i64","1"]},"ver":5,"del":false,"op":"c","ts":["t",{"s":0,"n":0,"o":0,"z":"UTC","a":"UTC"}]}`

func TestCodec_DecodeCraftedValidBody(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)
	d, err := c.Decode(craftBody(t, 1, testDB, testTable, []string{validRow}))
	require.NoError(t, err)
	require.Len(t, d.Batch.Actions, 1)
	assert.Equal(t, int64(1), d.Batch.Actions[0].Values["id"])
}

func TestCodec_DecodeMalicious(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)

	valid := craftBody(t, 1, testDB, testTable, []string{validRow})
	tampered := bytes.Replace(valid, []byte(`["i64","1"]`), []byte(`["i64","2"]`), 1)
	require.NotEqual(t, valid, tampered)

	var bomb bytes.Buffer
	zw, err := zstd.NewWriter(&bomb)
	require.NoError(t, err)
	_, err = zw.Write(bytes.Repeat([]byte(" "), 64<<20))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	require.Less(t, bomb.Len(), 64*1024, "the bomb must fit in a message")

	tests := []struct {
		name string
		body []byte
	}{
		{"empty body", nil},
		{"body over the SQS size limit", append([]byte("{"), bytes.Repeat([]byte(" "), config.SpillMaxMessageBytes)...)},
		{"unknown format prefix", []byte("x{}")},
		{"invalid JSON", []byte(`{"v":1,`)},
		{"trailing data", append(append([]byte{}, valid...), []byte(` {}`)...)},
		{"unknown envelope field", bytes.Replace(valid, []byte(`{"v":1,`), []byte(`{"v":1,"admin":true,`), 1)},
		{"wrong schema version", craftBody(t, 2, testDB, testTable, []string{validRow})},
		{"schema version zero", craftBody(t, 0, testDB, testTable, []string{validRow})},
		{"unmapped database", craftBody(t, 1, "system", "users", []string{validRow})},
		{"empty table", craftBody(t, 1, testDB, "", []string{validRow})},
		{"no rows", craftBody(t, 1, testDB, testTable, nil)},
		{"token does not match the rows", tampered},
		{"bad base64 after prefix", []byte("z***")},
		{"zstd garbage", []byte("z" + base64.StdEncoding.EncodeToString([]byte("not zstd at all")))},
		{"decompression bomb", []byte("z" + base64.StdEncoding.EncodeToString(bomb.Bytes()))},
		{"unknown row field", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `"ver":5`, `"ver":5,"sql":"DROP"`, 1)})},
		{"bad value tag", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `["i64","1"]`, `["evil","1"]`, 1)})},
		{"unknown operation", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `"op":"c"`, `"op":"x{label=\"boom\"}"`, 1)})},
		{"bad event time", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `"n":0,`, `"n":-5,`, 1)})},
		{"empty column name", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `"id":`, `"":`, 1)})},
		{"column name too long", craftBody(t, 1, testDB, testTable, []string{strings.Replace(validRow, `"id":`, `"`+strings.Repeat("c", 300)+`":`, 1)})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.Decode(tt.body)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidMessage)
		})
	}
}

func TestCodec_DecodeRowLimit(t *testing.T) {
	c, err := NewCodec(CodecConfig{
		SlotName:        testSlot,
		MaxMessageBytes: 64 * 1024,
		Compression:     config.SpillCompressionNone,
		TargetAllowed:   allowAnalytics,
		MaxRows:         2,
	})
	require.NoError(t, err)

	_, err = c.Decode(craftBody(t, 1, testDB, testTable, []string{validRow, validRow}))
	require.NoError(t, err)
	_, err = c.Decode(craftBody(t, 1, testDB, testTable, []string{validRow, validRow, validRow}))
	assert.ErrorIs(t, err, ErrInvalidMessage)
}

func TestCodec_DecodeChecksAllowlistOfThisProcess(t *testing.T) {
	permissive, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: 64 * 1024, Compression: config.SpillCompressionZSTD, TargetAllowed: func(string, string) bool { return true }})
	require.NoError(t, err)
	a := testAction(1, "x")
	a.Database, a.Table = "billing", "payments"
	b := testBatch(a)
	b.Database, b.Table = "billing", "payments"
	msgs, err := permissive.Encode(b)
	require.NoError(t, err)

	strict := newTestCodec(t, config.SpillCompressionZSTD, 64*1024)
	_, err = strict.Decode(msgs[0].Body)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidMessage)
}

func TestCodec_DecodeRejectsMessageFromAnotherSlot(t *testing.T) {
	other, err := NewCodec(CodecConfig{SlotName: "other_slot", MaxMessageBytes: 64 * 1024, Compression: config.SpillCompressionNone, TargetAllowed: allowAnalytics})
	require.NoError(t, err)
	msgs, err := other.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)

	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)
	_, err = c.Decode(msgs[0].Body)
	assert.ErrorIs(t, err, ErrInvalidMessage)
}

func TestCodec_DecodeErrorDoesNotLeakPayload(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionNone, 64*1024)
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
	c := newTestCodec(t, config.SpillCompressionZSTD, 8*1024)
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

// A decompressor bug (such as GO-2026-6865, a panic on crafted frames) must
// not crash the process: the message is refused like any other bad message.
func TestCodec_DecompressPanicIsAnInvalidMessage(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionZSTD, 64*1024)
	msgs, err := c.Encode(testBatch(testAction(1, "x")))
	require.NoError(t, err)

	c.decompress = func([]byte, []byte) ([]byte, error) { panic("crafted frame") }
	var decErr error
	require.NotPanics(t, func() { _, decErr = c.Decode(msgs[0].Body) })
	assert.ErrorIs(t, decErr, ErrInvalidMessage)
}

// Every value type must survive the real path, envelope and token included.
func TestCodec_TypeTableThroughMessages(t *testing.T) {
	cases := valueCases(t)
	for _, compression := range []config.SpillCompression{config.SpillCompressionNone, config.SpillCompressionZSTD} {
		t.Run(string(compression), func(t *testing.T) {
			c := newTestCodec(t, compression, config.SpillMaxMessageBytes)
			values := map[string]any{}
			for i, tc := range cases {
				values[fmt.Sprintf("c%03d", i)] = tc.value
			}
			a := testAction(1, "x")
			a.Values = values

			msgs, err := c.Encode(testBatch(a))
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			d, err := c.Decode(msgs[0].Body)
			require.NoError(t, err)
			got := d.Batch.Actions[0].Values
			for i, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					col := fmt.Sprintf("c%03d", i)
					require.Contains(t, got, col)
					assertSameValue(t, tc.value, got[col])
				})
			}
		})
	}
}

// Lowering clickhouse.spill.maxMessageBytes must not strand messages that
// were sent under a higher limit: decode accepts up to the SQS maximum.
func TestCodec_DecodeAcceptsMessagesFromAHigherLimit(t *testing.T) {
	big := newTestCodec(t, config.SpillCompressionNone, 64*1024)
	msgs, err := big.Encode(testBatch(testAction(1, strings.Repeat("v", 60*1024))))
	require.NoError(t, err)
	require.Greater(t, len(msgs[0].Body), 4096)

	small := newTestCodec(t, config.SpillCompressionNone, 4096)
	_, err = small.Decode(msgs[0].Body)
	assert.NoError(t, err)
}

func TestCodec_ChunksRespectMaxRows(t *testing.T) {
	for _, compression := range []config.SpillCompression{config.SpillCompressionNone, config.SpillCompressionZSTD} {
		t.Run(string(compression), func(t *testing.T) {
			c, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: 64 * 1024, Compression: compression, TargetAllowed: allowAnalytics, MaxRows: 2})
			require.NoError(t, err)
			var actions []clickhouse.Action
			for i := range 5 {
				actions = append(actions, testAction(int64(i+1), "x"))
			}
			msgs, err := c.Encode(testBatch(actions...))
			require.NoError(t, err)
			require.Len(t, msgs, 3)
			var got []clickhouse.Action
			for _, d := range decodeAll(t, c, msgs) {
				assert.LessOrEqual(t, len(d.Batch.Actions), 2)
				got = append(got, d.Batch.Actions...)
			}
			assertActionsEqual(t, actions, got)
		})
	}
}

func TestCodec_TokenLengthIsBounded(t *testing.T) {
	_, err := NewCodec(CodecConfig{SlotName: strings.Repeat("s", 64), MaxMessageBytes: 4096, Compression: config.SpillCompressionNone, TargetAllowed: allowAnalytics})
	assert.Error(t, err, "PostgreSQL slot names are at most 63 bytes")

	c, err := NewCodec(CodecConfig{SlotName: testSlot, MaxMessageBytes: 64 * 1024, Compression: config.SpillCompressionNone, TargetAllowed: func(string, string) bool { return true }})
	require.NoError(t, err)
	long := strings.Repeat("t", maxTokenBytes)
	a := testAction(1, "x")
	a.Table = long
	b := testBatch(a)
	b.Table = long
	_, err = c.Encode(b)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNotSpillable)
}

// Encode decodes what it produced before returning it: a message that would
// be refused on replay must never be acknowledged.
func TestCodec_EncodeSelfCheck(t *testing.T) {
	c := newTestCodec(t, config.SpillCompressionZSTD, 64*1024)
	c.decompress = func([]byte, []byte) ([]byte, error) { return nil, fmt.Errorf("simulated decoder failure") }
	_, err := c.Encode(testBatch(testAction(1, "x")))
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNotSpillable)
	assert.Equal(t, "self_check", NotSpillableReason(err))
}
