package clickhouse

import (
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type spyBatchColumn struct {
	appendedSlices []any
	appendedRows   []any
}

func (s *spyBatchColumn) Append(v any) error {
	s.appendedSlices = append(s.appendedSlices, v)
	return nil
}

func (s *spyBatchColumn) AppendRow(v any) error {
	s.appendedRows = append(s.appendedRows, v)
	return nil
}

func TestAppendColumn_TypedSlicesAndFallbacks(t *testing.T) {
	var cfg config.ClickHouseConfig
	cfg.SetDefault()

	uid := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	actions := []Action{
		{
			Type: ActionInsert,
			Values: map[string]any{
				"id":      int64(1),
				"name":    "Alice",
				"amount":  pgtype.Numeric{Int: big.NewInt(1250), Exp: -2, Valid: true},
				"uid":     uid,
				"created": now,
				"ip":      netip.MustParseAddr("10.0.0.1"),
				"tags":    []any{"a", "b"},
			},
			Version: 100,
		},
		{
			Type: ActionInsert,
			Values: map[string]any{
				"id":      int64(2),
				"name":    nil,
				"amount":  nil,
				"uid":     uid,
				"created": now,
				"ip":      "10.0.0.2",
				"tags":    nil,
			},
			Version:  200,
			IsDelete: true,
		},
	}

	t.Run("non-nullable Int64 uses []int64", func(t *testing.T) {
		spy := &spyBatchColumn{}
		err := AppendColumn(spy, ColumnInfo{Name: "id", Type: "Int64", BaseType: "Int64"}, actions, cfg)
		require.NoError(t, err)
		require.Len(t, spy.appendedSlices, 1)
		assert.Equal(t, []int64{1, 2}, spy.appendedSlices[0])
	})

	t.Run("Nullable(String) uses []*string with nil", func(t *testing.T) {
		spy := &spyBatchColumn{}
		err := AppendColumn(spy, ColumnInfo{Name: "name", Type: "Nullable(String)", BaseType: "String", Nullable: true}, actions, cfg)
		require.NoError(t, err)
		require.Len(t, spy.appendedSlices, 1)
		got := spy.appendedSlices[0].([]*string)
		require.Len(t, got, 2)
		require.NotNil(t, got[0])
		assert.Equal(t, "Alice", *got[0])
		assert.Nil(t, got[1])
	})

	t.Run("Nullable(Decimal(18,2)) uses []*decimal.Decimal", func(t *testing.T) {
		spy := &spyBatchColumn{}
		err := AppendColumn(spy, ColumnInfo{Name: "amount", Type: "Nullable(Decimal(18, 2))", BaseType: "Decimal(18, 2)", Nullable: true}, actions, cfg)
		require.NoError(t, err)
		got := spy.appendedSlices[0].([]*decimal.Decimal)
		require.Len(t, got, 2)
		assert.True(t, got[0].Equal(decimal.RequireFromString("12.50")))
		assert.Nil(t, got[1])
	})

	t.Run("UUID, DateTime64, IPv4 use typed slices", func(t *testing.T) {
		uidSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(uidSpy, ColumnInfo{Name: "uid", Type: "UUID", BaseType: "UUID"}, actions, cfg))
		assert.Equal(t, []uuid.UUID{uid, uid}, uidSpy.appendedSlices[0])

		tsSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(tsSpy, ColumnInfo{Name: "created", Type: "DateTime64(6, 'UTC')", BaseType: "DateTime64(6, 'UTC')"}, actions, cfg))
		assert.Equal(t, []time.Time{now, now}, tsSpy.appendedSlices[0])

		ipSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(ipSpy, ColumnInfo{Name: "ip", Type: "IPv4", BaseType: "IPv4"}, actions, cfg))
		assert.Equal(t, []net.IP{net.ParseIP("10.0.0.1").To4(), net.ParseIP("10.0.0.2").To4()}, ipSpy.appendedSlices[0])
	})

	t.Run("auto-injected _version and _is_deleted slices", func(t *testing.T) {
		verSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(verSpy, ColumnInfo{Name: "_version", Type: "UInt64", BaseType: "UInt64"}, actions, cfg))
		assert.Equal(t, []uint64{100, 200}, verSpy.appendedSlices[0])

		delSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(delSpy, ColumnInfo{Name: "_is_deleted", Type: "UInt8", BaseType: "UInt8"}, actions, cfg))
		assert.Equal(t, []uint8{0, 1}, delSpy.appendedSlices[0])
	})

	t.Run("Array uses AppendRow per element", func(t *testing.T) {
		arrSpy := &spyBatchColumn{}
		require.NoError(t, AppendColumn(arrSpy, ColumnInfo{Name: "tags", Type: "Array(String)", BaseType: "Array(String)"}, actions, cfg))
		assert.Empty(t, arrSpy.appendedSlices)
		assert.Equal(t, []any{[]string{"a", "b"}, []string{}}, arrSpy.appendedRows)
	})
}

func BenchmarkColumnarEncode(b *testing.B) {
	var cfg config.ClickHouseConfig
	cfg.SetDefault()

	const rows = 1000
	actions := make([]Action, rows)
	for i := range actions {
		actions[i] = Action{
			Type: ActionInsert,
			Values: map[string]any{
				"id":   int64(i),
				"name": "user_name",
			},
			Version: uint64(i + 1),
		}
	}

	idCol := ColumnInfo{Name: "id", Type: "Int64", BaseType: "Int64"}
	nameCol := ColumnInfo{Name: "name", Type: "String", BaseType: "String"}
	verCol := ColumnInfo{Name: "_version", Type: "UInt64", BaseType: "UInt64"}
	col := &spyBatchColumn{}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		col.appendedSlices = col.appendedSlices[:0]
		_ = AppendColumn(col, idCol, actions, cfg)
		_ = AppendColumn(col, nameCol, actions, cfg)
		_ = AppendColumn(col, verCol, actions, cfg)
	}
}
