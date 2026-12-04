package clickhouse

import (
	"math"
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

func TestUnwrapColumnType(t *testing.T) {
	base, nullable := UnwrapColumnType("LowCardinality(Nullable(String))")
	assert.Equal(t, "String", base)
	assert.True(t, nullable)

	base, nullable = UnwrapColumnType("Nullable(Decimal(18, 2))")
	assert.Equal(t, "Decimal(18, 2)", base)
	assert.True(t, nullable)

	base, nullable = UnwrapColumnType("DateTime64(6, 'UTC')")
	assert.Equal(t, "DateTime64(6, 'UTC')", base)
	assert.False(t, nullable)
}

func TestConvertValue_PrimitivesAndNumerics(t *testing.T) {
	v, err := ConvertValue(int16(42), "Int16", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, int16(42), v)

	v, err = ConvertValue(true, "UInt8", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, uint8(1), v)

	v, err = ConvertValue(true, "Bool", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, true, v)

	v, err = ConvertValue([]byte{0x01, 0x02, 0xff}, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, "\x01\x02\xff", v)

	// pgtype.Numeric -> Decimal
	num := pgtype.Numeric{Int: big.NewInt(12345), Exp: -2, Valid: true}
	v, err = ConvertValue(num, "Decimal(18, 2)", false, config.NullPolicyDefault)
	require.NoError(t, err)
	d, ok := v.(decimal.Decimal)
	require.True(t, ok)
	assert.Equal(t, "123.45", d.String())

	// pgtype.Numeric NaN -> Decimal error, String ok, Float64 NaN
	nanNum := pgtype.Numeric{NaN: true, Valid: true}
	_, err = ConvertValue(nanNum, "Decimal(18, 2)", false, config.NullPolicyDefault)
	require.Error(t, err)

	v, err = ConvertValue(nanNum, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, "NaN", v)

	v, err = ConvertValue(nanNum, "Float64", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.True(t, math.IsNaN(v.(float64)))
}

func TestConvertValue_UUIDDatesTimesAndNet(t *testing.T) {
	uid := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	var rawUID [16]byte
	copy(rawUID[:], uid[:])

	v, err := ConvertValue(rawUID, "UUID", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, uid, v)

	v, err = ConvertValue(rawUID, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, uid.String(), v)

	// Date32 supports pre-1970 and post-2149 dates
	oldDate := time.Date(1950, 5, 1, 0, 0, 0, 0, time.UTC)
	_, err = ConvertValue(oldDate, "Date", false, config.NullPolicyDefault)
	require.Error(t, err)

	v, err = ConvertValue(oldDate, "Date32", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, oldDate, v)

	futureDate := time.Date(2250, 1, 2, 0, 0, 0, 0, time.UTC)
	v, err = ConvertValue(futureDate, "Date32", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, futureDate, v)

	// Timestamptz converted to UTC
	loc := time.FixedZone("TRT", 3*3600)
	ts := time.Date(2026, 12, 3, 10, 30, 0, 123456000, loc)
	v, err = ConvertValue(ts, "DateTime64(6, 'UTC')", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, ts.UTC(), v)

	// Infinity date rejected
	_, err = ConvertValue(pgtype.Date{InfinityModifier: pgtype.Infinity, Valid: true}, "Date32", false, config.NullPolicyDefault)
	require.Error(t, err)

	// Time & Interval -> String
	v, err = ConvertValue(pgtype.Time{Microseconds: 3661_000500, Valid: true}, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, "01:01:01.000500", v)

	v, err = ConvertValue(pgtype.Interval{Months: 14, Days: 3, Microseconds: 2_500_000, Valid: true}, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, "P1Y2M3DT2.5S", v)

	// inet / cidr -> IPv4 / IPv6 / String
	prefix := netip.MustParsePrefix("192.168.1.10/24")
	v, err = ConvertValue(prefix, "IPv4", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, net.ParseIP("192.168.1.10").To4(), v)

	v6 := netip.MustParseAddr("2001:db8::1")
	v, err = ConvertValue(v6, "IPv6", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, net.ParseIP("2001:db8::1").To16(), v)

	v, err = ConvertValue(prefix, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, "192.168.1.10/24", v)
}

func TestConvertValue_JSONAndArrays(t *testing.T) {
	v, err := ConvertValue(map[string]any{"k": "v", "n": 1}, "String", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.JSONEq(t, `{"k":"v","n":1}`, v.(string))

	// Nil array becomes empty typed slice
	v, err = ConvertValue(nil, "Array(Int64)", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, []int64{}, v)

	// []any -> []int32
	v, err = ConvertValue([]any{int32(1), int64(2), "3"}, "Array(Int32)", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.Equal(t, []int32{1, 2, 3}, v)

	// Array(Nullable(String)) with nil elements
	v, err = ConvertValue([]any{"a", nil, "b"}, "Array(Nullable(String))", false, config.NullPolicyDefault)
	require.NoError(t, err)
	res, ok := v.([]*string)
	require.True(t, ok)
	require.Len(t, res, 3)
	assert.Equal(t, "a", *res[0])
	assert.Nil(t, res[1])
	assert.Equal(t, "b", *res[2])
}

func TestConvertValue_NullHandling(t *testing.T) {
	// Nullable returns nil
	v, err := ConvertValue(nil, "Nullable(String)", false, config.NullPolicyError)
	require.NoError(t, err)
	assert.Nil(t, v)

	// Non-nullable with NullPolicyError fails on insert/update
	_, err = ConvertValue(nil, "String", false, config.NullPolicyError)
	require.Error(t, err)

	// Non-nullable on Delete tombstone ALWAYS fills zero value even under NullPolicyError
	v, err = ConvertValue(nil, "String", true, config.NullPolicyError)
	require.NoError(t, err)
	assert.Equal(t, "", v)

	v, err = ConvertValue(nil, "Int64", true, config.NullPolicyError)
	require.NoError(t, err)
	assert.Equal(t, int64(0), v)
}

// A NaN or infinite float has no Decimal value. shopspring/decimal panics on
// it, and a panic in an async flush goroutine would crash the process.
func TestConvertValue_NonFiniteFloatToDecimalIsAnError(t *testing.T) {
	for _, v := range []any{
		math.NaN(), math.Inf(1), math.Inf(-1),
		float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1)),
	} {
		for _, chType := range []string{"Decimal(18, 2)", "Nullable(Decimal(38, 10))"} {
			var err error
			require.NotPanics(t, func() {
				_, err = ConvertValue(v, chType, false, config.NullPolicyDefault)
			}, "%T %v into %s", v, v, chType)
			assert.Error(t, err, "%T %v into %s", v, v, chType)
		}
	}

	got, err := ConvertValue(1.25, "Decimal(18, 2)", false, config.NullPolicyDefault)
	require.NoError(t, err)
	assert.True(t, decimal.RequireFromString("1.25").Equal(got.(decimal.Decimal)))
}
