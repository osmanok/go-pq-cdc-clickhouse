package spill

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustNumeric(s string) pgtype.Numeric {
	var n pgtype.Numeric
	if err := n.Scan(s); err != nil {
		panic(err)
	}
	return n
}

func roundTripValue(t *testing.T, v any) any {
	t.Helper()
	enc, err := encodeValue(v, 0)
	require.NoError(t, err)
	raw, err := json.Marshal(enc)
	require.NoError(t, err)
	got, err := decodeValue(raw, 0)
	require.NoError(t, err, "decode %s", raw)
	return got
}

// assertSameValue checks got is the same Go value as want: same dynamic type
// and same content.
func assertSameValue(t *testing.T, want, got any) {
	t.Helper()
	require.Equal(t, reflect.TypeOf(want), reflect.TypeOf(got), "type changed")
	switch w := want.(type) {
	case float64:
		assert.Equal(t, math.Float64bits(w), math.Float64bits(got.(float64)))
	case time.Time:
		g := got.(time.Time)
		assert.True(t, w.Equal(g), "want %s got %s", w, g)
		assert.Equal(t, w.Location().String(), g.Location().String())
	case pgtype.Numeric:
		g := got.(pgtype.Numeric)
		assert.Equal(t, w.Exp, g.Exp)
		assert.Equal(t, w.NaN, g.NaN)
		assert.Equal(t, w.InfinityModifier, g.InfinityModifier)
		assert.Equal(t, w.Valid, g.Valid)
		assert.Equal(t, w.Int == nil, g.Int == nil)
		if w.Int != nil {
			assert.Zero(t, w.Int.Cmp(g.Int))
		}
	case []any:
		g := got.([]any)
		require.Equal(t, w == nil, g == nil)
		require.Len(t, g, len(w))
		for i := range w {
			assertSameValue(t, w[i], g[i])
		}
	case map[string]any:
		g := got.(map[string]any)
		require.Equal(t, w == nil, g == nil)
		require.Len(t, g, len(w))
		for k := range w {
			assertSameValue(t, w[k], g[k])
		}
	default:
		assert.Equal(t, want, got)
	}
}

// assertSameConversion checks the value written to ClickHouse is unchanged.
func assertSameConversion(t *testing.T, want, got any, chType string) {
	t.Helper()
	wv, wErr := clickhouse.ConvertValue(want, chType, false, config.NullPolicyDefault)
	gv, gErr := clickhouse.ConvertValue(got, chType, false, config.NullPolicyDefault)
	if wErr != nil {
		assert.Error(t, gErr, chType)
		return
	}
	require.NoError(t, gErr, chType)
	switch w := wv.(type) {
	case decimal.Decimal:
		assert.True(t, w.Equal(gv.(decimal.Decimal)), "%s: want %s got %s", chType, w, gv)
	case float64:
		assert.Equal(t, math.Float64bits(w), math.Float64bits(gv.(float64)), chType)
	default:
		assert.Equal(t, wv, gv, chType)
	}
}

type valueCase struct {
	name    string
	value   any
	chTypes []string
}

// valueCases covers every Go type go-pq-cdc produces for the supported
// PostgreSQL types (uuid, text/varchar, integer, bigint, boolean, numeric,
// double precision, timestamp, date, time, json/jsonb, and their arrays).
func valueCases() []valueCase {
	ts := time.Date(2024, 3, 10, 7, 30, 15, 123456000, time.UTC)
	id := [16]byte(uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479"))
	return []valueCase{
		{"NULL", nil, []string{"Nullable(String)", "String", "Int64", "Array(Int32)", "UUID"}},
		{"boolean true", true, []string{"Bool", "UInt8"}},
		{"boolean false", false, []string{"Bool", "UInt8"}},
		{"integer min", int32(math.MinInt32), []string{"Int32", "Int64"}},
		{"integer max", int32(math.MaxInt32), []string{"Int32", "Int64"}},
		{"bigint min", int64(math.MinInt64), []string{"Int64"}},
		{"bigint above float64 precision", int64(9007199254740993), []string{"Int64", "String"}},
		{"double", 0.1, []string{"Float64", "Float32"}},
		{"double max", math.MaxFloat64, []string{"Float64"}},
		{"double negative zero", math.Copysign(0, -1), []string{"Float64"}},
		{"double NaN", math.NaN(), []string{"Float64"}},
		{"double +Infinity", math.Inf(1), []string{"Float64"}},
		{"double -Infinity", math.Inf(-1), []string{"Float64"}},
		{"text", "hello", []string{"String", "Nullable(String)"}},
		{"text empty", "", []string{"String"}},
		{"text unicode", "ğüşİöç 日本 🚀", []string{"String"}},
		{"text with NUL, controls, quotes and HTML", "a\x00b\t\n\"\\<>&", []string{"String"}},
		{"text with U+FFFE and U+FFFF", "a￾b￿", []string{"String"}},
		{"text invalid UTF-8", "ok\xff\xfe", []string{"String"}},
		{"uuid", id, []string{"UUID", "String"}},
		{"numeric", mustNumeric("12345678901234567890.123456789"), []string{"Decimal(38, 9)", "String"}},
		{"numeric negative small", mustNumeric("-0.000000001"), []string{"Decimal(18, 9)"}},
		{"numeric trailing zeros", mustNumeric("1.2300"), []string{"Decimal(18, 4)", "String"}},
		{"numeric huge", mustNumeric(strings.Repeat("9", 120) + "." + strings.Repeat("1", 30)), []string{"String"}},
		{"numeric NaN", pgtype.Numeric{NaN: true, Valid: true}, []string{"Decimal(18, 2)", "String"}},
		{"numeric Infinity", pgtype.Numeric{InfinityModifier: pgtype.Infinity, Valid: true}, []string{"String"}},
		{"numeric -Infinity", pgtype.Numeric{InfinityModifier: pgtype.NegativeInfinity, Valid: true}, []string{"String"}},
		{"timestamp", ts, []string{"DateTime64(6)", "DateTime", "Date"}},
		{"timestamp before 1970", time.Date(1900, 1, 1, 0, 0, 0, 1000, time.UTC), []string{"DateTime64(6)"}},
		{"timestamp year 1", time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), []string{"DateTime64(6)"}},
		{"timestamp PostgreSQL max year", time.Date(294276, 12, 31, 23, 59, 59, 999999000, time.UTC), []string{"DateTime64(6)"}},
		{"date", time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), []string{"Date", "Date32"}},
		{"time", pgtype.Time{Microseconds: 45296789012, Valid: true}, []string{"String"}},
		{"time midnight", pgtype.Time{Microseconds: 0, Valid: true}, []string{"String"}},
		{"uuid[] with NULL", []any{id, nil}, []string{"Array(Nullable(UUID))", "Array(UUID)"}},
		{"varchar[]", []any{"a", "", "ğ", nil}, []string{"Array(Nullable(String))"}},
		{"integer[]", []any{int32(1), nil, int32(-3)}, []string{"Array(Nullable(Int32))", "Array(Int32)"}},
		{"empty array", []any{}, []string{"Array(Int32)"}},
		{"jsonb object", map[string]any{
			"amount": 1234.5,
			"tags":   []any{"x", true, nil, 1e21},
			"nested": map[string]any{"deep": map[string]any{}},
			"ünï":    "çødé",
		}, []string{"JSON", "String"}},
		{"jsonb array", []any{float64(1), "two"}, []string{"String"}},
		{"jsonb scalar string", "s", []string{"JSON", "String"}},
		{"jsonb scalar number", float64(42), []string{"String"}},
	}
}

func TestValueRoundTrip(t *testing.T) {
	for _, tt := range valueCases() {
		t.Run(tt.name, func(t *testing.T) {
			got := roundTripValue(t, tt.value)
			assertSameValue(t, tt.value, got)
			for _, chType := range tt.chTypes {
				assertSameConversion(t, tt.value, got, chType)
			}
		})
	}
}

func TestEncodeValue_Unsupported(t *testing.T) {
	deep := any(int64(1))
	for range maxValueDepth + 1 {
		deep = []any{deep}
	}
	istanbul, err := time.LoadLocation("Europe/Istanbul")
	require.NoError(t, err)

	for name, v := range map[string]any{
		"smallint":                   int16(1),
		"real":                       float32(1),
		"bytea":                      []byte{1},
		"uuid.UUID":                  uuid.New(),
		"decimal.Decimal":            decimal.New(1, 0),
		"infinity timestamp":         pgtype.Infinity,
		"interval":                   pgtype.Interval{Valid: true},
		"numeric not valid":          pgtype.Numeric{},
		"time not valid":             pgtype.Time{},
		"time out of range":          pgtype.Time{Microseconds: 86_400_000_001, Valid: true},
		"timestamp not in UTC":       time.Date(2024, 1, 1, 0, 0, 0, 0, istanbul),
		"struct":                     struct{}{},
		"pointer":                    new(string),
		"typed slice":                []int32{1},
		"object key not valid UTF-8": map[string]any{"a\xff": int64(1)},
		"unsupported inside array":   []any{int64(1), int16(2)},
		"nesting too deep":           deep,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := encodeValue(v, 0)
			assert.ErrorIs(t, err, ErrUnsupportedValue)
		})
	}
}

func TestDecodeValue_Malicious(t *testing.T) {
	deep := `["i64","1"]`
	for range maxValueDepth + 1 {
		deep = `["arr",[` + deep + `]]`
	}
	for name, raw := range map[string]string{
		"not an array":             `{"t":"s"}`,
		"empty array":              `[]`,
		"unknown tag":              `["evil","x"]`,
		"missing payload":          `["s"]`,
		"extra element":            `["s","a","b"]`,
		"null with payload":        `["z",1]`,
		"int32 out of range":       `["i32","2147483648"]`,
		"int not a number":         `["i64","1e3"]`,
		"int as JSON number":       `["i64",5]`,
		"int with spaces":          `["i64"," 5"]`,
		"float not a number":       `["f64","abc"]`,
		"float hex":                `["f64","0x1p3"]`,
		"bool as string":           `["b","true"]`,
		"bad base64":               `["sb","***"]`,
		"uuid wrong length":        `["a16","abcd"]`,
		"uuid not hex":             `["a16","zz000000000000000000000000000000"]`,
		"time nanos out of range":  `["t",[0,1000000000]]`,
		"time negative nanos":      `["t",[0,-1]]`,
		"time wrong shape":         `["t",[0]]`,
		"time of day out of range": `["pgt","86400000001"]`,
		"numeric not decimal":      `["num",{"i":"0x1f","e":0}]`,
		"numeric unknown field":    `["num",{"i":"1","e":0,"x":1}]`,
		"numeric NaN and number":   `["num",{"i":"1","nan":true}]`,
		"numeric bad infinity":     `["num",{"inf":7}]`,
		"numeric empty":            `["num",{}]`,
		"array not an array":       `["arr","x"]`,
		"object not an object":     `["obj",[1]]`,
		"bad element in array":     `["arr",[["i32","x"]]]`,
		"bad element in object":    `["obj",{"a":["b",1]}]`,
		"nesting too deep":         deep,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeValue(json.RawMessage(raw), 0)
			assert.Error(t, err)
		})
	}
}

func TestDecodeValue_ErrorDoesNotLeakPayload(t *testing.T) {
	const secret = "4111111111111111"
	for _, raw := range []string{
		`["i64","` + secret + `x"]`,
		`["f64","` + secret + `x"]`,
		`["num",{"i":"` + secret + `x","e":0}]`,
		`["a16","` + secret + `"]`,
		`["` + secret + `"]`,
		`["` + secret + `",1]`,
		`["` + secret + `",1,2]`,
	} {
		_, err := decodeValue(json.RawMessage(raw), 0)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), secret)
	}
}
