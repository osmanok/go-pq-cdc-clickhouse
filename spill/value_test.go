package spill

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"io"
	"math"
	"math/big"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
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

func strPtr(s string) *string { return &s }

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

func mustNumeric(t *testing.T, s string) pgtype.Numeric {
	t.Helper()
	var n pgtype.Numeric
	require.NoError(t, n.Scan(s))
	return n
}

// roundTripValue encodes v as a tagged value, marshals it to JSON the way a
// message body does, and decodes it back.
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

// assertSameValue checks that got is the same Go value as want: same dynamic
// type and same content. Times must be the same instant, wall clock and zone.
func assertSameValue(t *testing.T, want, got any) {
	t.Helper()
	require.Equal(t, reflect.TypeOf(want), reflect.TypeOf(got), "type changed")
	switch w := want.(type) {
	case time.Time:
		g := got.(time.Time)
		assert.True(t, w.Equal(g), "instant: want %s got %s", w, g)
		assertSameZone(t, w, g)
	case float32:
		g := got.(float32)
		if math.IsNaN(float64(w)) {
			assert.True(t, math.IsNaN(float64(g)))
			return
		}
		assert.Equal(t, math.Float32bits(w), math.Float32bits(g))
	case float64:
		g := got.(float64)
		if math.IsNaN(w) {
			assert.True(t, math.IsNaN(g))
			return
		}
		assert.Equal(t, math.Float64bits(w), math.Float64bits(g))
	case pgtype.Numeric:
		g := got.(pgtype.Numeric)
		assert.Equal(t, w.Exp, g.Exp)
		assert.Equal(t, w.NaN, g.NaN)
		assert.Equal(t, w.InfinityModifier, g.InfinityModifier)
		assert.Equal(t, w.Valid, g.Valid)
		if w.Int == nil {
			assert.Nil(t, g.Int)
		} else {
			require.NotNil(t, g.Int)
			assert.Zero(t, w.Int.Cmp(g.Int))
		}
	case decimal.Decimal:
		g := got.(decimal.Decimal)
		assert.True(t, w.Equal(g), "value: want %s got %s", w, g)
		assert.Equal(t, w.Exponent(), g.Exponent(), "scale changed")
	case pgtype.Date:
		g := got.(pgtype.Date)
		assert.Equal(t, w.Valid, g.Valid)
		assert.Equal(t, w.InfinityModifier, g.InfinityModifier)
		assertSameValue(t, w.Time, g.Time)
	case pgtype.Timestamp:
		g := got.(pgtype.Timestamp)
		assert.Equal(t, w.Valid, g.Valid)
		assert.Equal(t, w.InfinityModifier, g.InfinityModifier)
		assertSameValue(t, w.Time, g.Time)
	case pgtype.Timestamptz:
		g := got.(pgtype.Timestamptz)
		assert.Equal(t, w.Valid, g.Valid)
		assert.Equal(t, w.InfinityModifier, g.InfinityModifier)
		assertSameValue(t, w.Time, g.Time)
	case []any:
		g := got.([]any)
		require.Equal(t, w == nil, g == nil, "nil-ness changed")
		require.Len(t, g, len(w))
		for i := range w {
			assertSameValue(t, w[i], g[i])
		}
	case map[string]any:
		g := got.(map[string]any)
		require.Equal(t, w == nil, g == nil, "nil-ness changed")
		require.Len(t, g, len(w))
		for k := range w {
			require.Contains(t, g, k)
			assertSameValue(t, w[k], g[k])
		}
	case []byte:
		g := got.([]byte)
		assert.Equal(t, w == nil, g == nil, "nil-ness changed")
		assert.Equal(t, w, g)
	default:
		assert.Equal(t, want, got)
	}
}

func assertSameZone(t *testing.T, want, got time.Time) {
	t.Helper()
	wName, wOff := want.Zone()
	gName, gOff := got.Zone()
	assert.Equal(t, wOff, gOff, "zone offset changed")
	assert.Equal(t, wName, gName, "zone abbreviation changed")
	assert.Equal(t, want.Format(time.RFC3339Nano), got.Format(time.RFC3339Nano), "wall clock changed")
	// "Local" and names that are not zone names (such as a TZ file path)
	// are not carried: the instant, offset and abbreviation are, and they
	// are all ClickHouse uses.
	if loc := want.Location().String(); loc != "Local" && zoneNameForEncoding(loc) != "" {
		assert.Equal(t, loc, got.Location().String(), "location changed")
	}
}

// assertSameConversion checks that the value written to ClickHouse does not
// change: ConvertValue must give the same result (or the same failure) for
// the original and the round-tripped value.
func assertSameConversion(t *testing.T, want, got any, chType string) {
	t.Helper()
	for _, isDelete := range []bool{false, true} {
		wv, wErr := clickhouse.ConvertValue(want, chType, isDelete, config.NullPolicyDefault)
		gv, gErr := clickhouse.ConvertValue(got, chType, isDelete, config.NullPolicyDefault)
		if wErr != nil {
			assert.Error(t, gErr, "%s: original failed but round-tripped value converted", chType)
			continue
		}
		require.NoError(t, gErr, "%s", chType)
		switch w := wv.(type) {
		case time.Time:
			assert.True(t, w.Equal(gv.(time.Time)), "%s: want %s got %s", chType, w, gv)
			assert.Equal(t, w.Format(time.RFC3339Nano), gv.(time.Time).Format(time.RFC3339Nano), chType)
		case decimal.Decimal:
			assert.True(t, w.Equal(gv.(decimal.Decimal)), "%s: want %s got %s", chType, w, gv)
		case float32:
			assert.Equal(t, math.Float32bits(w), math.Float32bits(gv.(float32)), chType)
		case float64:
			// Bitwise, so NaN compares equal to NaN and -0 differs from 0.
			assert.Equal(t, math.Float64bits(w), math.Float64bits(gv.(float64)), chType)
		default:
			assert.Equal(t, wv, gv, chType)
		}
	}
}

type valueCase struct {
	name    string
	value   any
	chTypes []string
}

func TestValueRoundTrip(t *testing.T) {
	for _, tt := range valueCases(t) {
		t.Run(tt.name, func(t *testing.T) {
			got := roundTripValue(t, tt.value)
			assertSameValue(t, tt.value, got)
			for _, chType := range tt.chTypes {
				assertSameConversion(t, tt.value, got, chType)
			}
		})
	}
}

// valueCases covers every Go type the codec carries, at its edges.
func valueCases(t *testing.T) []valueCase {
	t.Helper()
	istanbul := mustLoc(t, "Europe/Istanbul")
	newYork := mustLoc(t, "America/New_York")
	ts := time.Date(2024, 3, 10, 7, 30, 15, 123456789, time.UTC)

	intTypes := []string{"Int64", "UInt64", "Int8", "Float64", "Decimal(38, 0)", "String", "Nullable(Int32)"}
	floatTypes := []string{"Float32", "Float64", "Int64", "Decimal(38, 10)", "String"}
	timeTypes := []string{"DateTime", "DateTime64(9, 'UTC')", "DateTime64(6)", "Date", "Date32", "String", "Nullable(DateTime64(3))"}
	stringTypes := []string{"String", "FixedString(32)", "Nullable(String)", "JSON", "UUID", "Int64", "Enum8('a' = 1)"}

	return []valueCase{
		{"nil", nil, []string{"Nullable(String)", "String", "Int64", "Array(Int32)", "UUID", "DateTime64(6)"}},
		{"bool true", true, []string{"Bool", "UInt8", "Int64", "String"}},
		{"bool false", false, []string{"Bool", "UInt8", "String"}},
		{"int", int(-42), intTypes},
		{"int8 min", int8(math.MinInt8), intTypes},
		{"int8 max", int8(math.MaxInt8), intTypes},
		{"int16 min", int16(math.MinInt16), intTypes},
		{"int32 min", int32(math.MinInt32), intTypes},
		{"int32 max (also a qchar rune)", int32(math.MaxInt32), intTypes},
		{"int64 min", int64(math.MinInt64), intTypes},
		{"int64 max", int64(math.MaxInt64), intTypes},
		{"int64 above float64 precision", int64(9007199254740993), intTypes},
		{"uint", uint(7), intTypes},
		{"uint8 max", uint8(math.MaxUint8), intTypes},
		{"uint16 max", uint16(math.MaxUint16), intTypes},
		{"uint32 max (oid, xid)", uint32(math.MaxUint32), intTypes},
		{"uint64 max (xid8)", uint64(math.MaxUint64), intTypes},
		{"float32", float32(3.1415927), floatTypes},
		{"float32 smallest subnormal", float32(math.SmallestNonzeroFloat32), floatTypes},
		{"float32 max", float32(math.MaxFloat32), floatTypes},
		{"float64 0.1", 0.1, floatTypes},
		{"float64 max", math.MaxFloat64, floatTypes},
		{"float64 smallest subnormal", math.SmallestNonzeroFloat64, floatTypes},
		{"float64 negative zero", math.Copysign(0, -1), floatTypes},
		{"float64 NaN", math.NaN(), floatTypes},
		{"float64 +Inf", math.Inf(1), floatTypes},
		{"float64 -Inf", math.Inf(-1), floatTypes},
		{"float32 NaN", float32(math.NaN()), floatTypes},
		{"string ascii", "hello", stringTypes},
		{"string empty", "", stringTypes},
		{"string unicode", "ğüşİöç 日本 🚀", stringTypes},
		{"string with NUL and controls", "a\x00b\x01\t\n\r\"\\<>&", stringTypes},
		{"string invalid UTF-8", "ok\xff\xfe\xc3", stringTypes},
		{"string with U+FFFE", "a￾b", stringTypes},
		{"string with U+FFFF", "a￿b", stringTypes},
		{"string uuid text", "6ba7b810-9dad-11d1-80b4-00c04fd430c8", stringTypes},
		{"string json text", `{"a":[1,2,{"b":null}]}`, stringTypes},
		{"bytes", []byte{0x00, 0x01, 0xfe, 0xff}, []string{"String", "Nullable(String)", "FixedString(4)"}},
		{"bytes 16 (uuid column)", []byte("0123456789abcdef"), []string{"UUID", "String"}},
		{"bytes empty", []byte{}, []string{"String", "Nullable(String)"}},
		{"bytes nil", []byte(nil), []string{"String", "Nullable(String)"}},
		{"time UTC nanoseconds", ts, timeTypes},
		{"time Europe/Istanbul", ts.In(istanbul), timeTypes},
		{"time America/New_York in DST gap edge", time.Date(2024, 3, 10, 3, 0, 0, 1, newYork), timeTypes},
		{"time fixed +05:30", ts.In(time.FixedZone("IST", 5*3600+1800)), timeTypes},
		{"time fixed unnamed negative offset", ts.In(time.FixedZone("", -(3*3600 + 45*60))), timeTypes},
		{"time Local", ts.In(time.Local), timeTypes},
		{"time zero value", time.Time{}, timeTypes},
		{"time year 1 microsecond", time.Date(1, 1, 1, 0, 0, 0, 1000, time.UTC), timeTypes},
		{"time far future (PostgreSQL max year)", time.Date(294276, 12, 31, 23, 59, 59, 999999000, time.UTC), timeTypes},
		{"time before 1970", time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), timeTypes},
		{"infinity", pgtype.Infinity, timeTypes},
		{"negative infinity", pgtype.NegativeInfinity, timeTypes},
		{"numeric", mustNumeric(t, "12345678901234567890.123456789"), []string{"Decimal(38, 9)", "Decimal(76, 20)", "String", "Float64", "Int64"}},
		{"numeric negative small", mustNumeric(t, "-0.000000001"), []string{"Decimal(18, 9)", "String", "Float64"}},
		{"numeric trailing zeros", mustNumeric(t, "1.2300"), []string{"Decimal(18, 4)", "String"}},
		{"numeric huge", mustNumeric(t, strings.Repeat("9", 120)+"."+strings.Repeat("1", 30)), []string{"String", "Float64"}},
		{"numeric NaN", pgtype.Numeric{NaN: true, Valid: true}, []string{"Decimal(18, 2)", "String", "Float64"}},
		{"numeric +Infinity", pgtype.Numeric{InfinityModifier: pgtype.Infinity, Valid: true}, []string{"Decimal(18, 2)", "String", "Float64"}},
		{"numeric -Infinity", pgtype.Numeric{InfinityModifier: pgtype.NegativeInfinity, Valid: true}, []string{"Decimal(18, 2)", "String"}},
		{"numeric NULL", pgtype.Numeric{}, []string{"Nullable(Decimal(18, 2))", "Decimal(18, 2)", "String"}},
		{"decimal keeps scale", decimal.RequireFromString("1.20"), []string{"Decimal(18, 2)", "String", "Float64"}},
		{"decimal large negative", decimal.RequireFromString("-98765432109876543210.0123456789"), []string{"Decimal(38, 10)", "String"}},
		{"decimal positive exponent", decimal.New(5, 3), []string{"Decimal(18, 2)", "String", "Int64"}},
		{"uuid.UUID", uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"), []string{"UUID", "String", "Nullable(UUID)"}},
		{"[16]byte (pgx uuid)", [16]byte(uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479")), []string{"UUID", "String"}},
		{"pgtype.UUID", pgtype.UUID{Bytes: uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479"), Valid: true}, []string{"UUID", "String"}},
		{"pgtype.UUID NULL", pgtype.UUID{}, []string{"Nullable(UUID)", "UUID"}},
		{"pgtype.Time", pgtype.Time{Microseconds: 45296789012, Valid: true}, []string{"String"}},
		{"pgtype.Time NULL", pgtype.Time{}, []string{"Nullable(String)", "String"}},
		{"pgtype.Interval", pgtype.Interval{Months: 14, Days: -3, Microseconds: 1500000, Valid: true}, []string{"String"}},
		{"pgtype.Date", pgtype.Date{Time: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), Valid: true}, []string{"Date", "Date32", "DateTime"}},
		{"pgtype.Date infinity", pgtype.Date{InfinityModifier: pgtype.Infinity, Valid: true}, []string{"Date", "DateTime"}},
		{"pgtype.Timestamp", pgtype.Timestamp{Time: ts, Valid: true}, []string{"DateTime64(6)", "Date"}},
		{"pgtype.Timestamptz", pgtype.Timestamptz{Time: ts.In(istanbul), Valid: true}, []string{"DateTime64(6)", "Date"}},
		{"pgtype.Timestamptz -infinity", pgtype.Timestamptz{InfinityModifier: pgtype.NegativeInfinity, Valid: true}, []string{"DateTime64(6)"}},
		{"inet prefix v4", netip.MustParsePrefix("10.1.2.3/8"), []string{"IPv4", "IPv6", "String"}},
		{"inet prefix v6", netip.MustParsePrefix("2001:db8::1/32"), []string{"IPv6", "IPv4", "String"}},
		{"inet prefix zero", netip.Prefix{}, []string{"IPv4", "String"}},
		{"netip.Addr v4", netip.MustParseAddr("192.168.1.10"), []string{"IPv4", "IPv6", "String"}},
		{"netip.Addr v6 with zone", netip.MustParseAddr("fe80::1%eth0"), []string{"IPv6", "String"}},
		{"netip.Addr v4-mapped v6", netip.MustParseAddr("::ffff:10.0.0.1"), []string{"IPv4", "IPv6", "String"}},
		{"netip.Addr zero", netip.Addr{}, []string{"IPv4", "IPv6", "String"}},
		{"net.IP 4-byte", net.IPv4(10, 0, 0, 1).To4(), []string{"IPv4", "IPv6", "String"}},
		{"net.IP 16-byte form of v4", net.IPv4(10, 0, 0, 1), []string{"IPv4", "IPv6", "String"}},
		{"net.IP nil", net.IP(nil), []string{"Nullable(IPv4)", "IPv4"}},
		{"macaddr", net.HardwareAddr{0x08, 0x00, 0x2b, 0x01, 0x02, 0x03}, []string{"String"}},
		{"hstore", pgtype.Hstore{"a": strPtr("1"), "b": nil, "ç": strPtr("")}, []string{"String", "JSON"}},
		{"hstore nil", pgtype.Hstore(nil), []string{"Nullable(String)"}},
		{"array of int32 with NULL", []any{int32(1), nil, int32(-3)}, []string{"Array(Nullable(Int32))", "Array(Int64)", "String"}},
		{"array of text", []any{"a", "", "ğ"}, []string{"Array(String)", "String"}},
		{"array of numeric", []any{mustNumeric(t, "1.5"), mustNumeric(t, "-2.25")}, []string{"Array(Decimal(18, 2))"}},
		{"array of uuid", []any{[16]byte(uuid.MustParse("f47ac10b-58cc-4372-a567-0e02b2c3d479"))}, []string{"Array(UUID)"}},
		{"array of timestamptz", []any{ts, ts.In(istanbul)}, []string{"Array(DateTime64(6))"}},
		{"nested array", []any{[]any{int64(1), int64(2)}, []any{}}, []string{"Array(Array(Int64))", "String"}},
		{"empty array", []any{}, []string{"Array(Int32)", "String"}},
		{"nil array", []any(nil), []string{"Array(Int32)", "Nullable(String)"}},
		{"jsonb object", map[string]any{
			"amount": 1234.5,
			"tags":   []any{"x", true, nil, 1e21},
			"nested": map[string]any{"deep": map[string]any{}},
			"ünï":    "çødé",
		}, []string{"JSON", "String"}},
		{"jsonb scalar number", float64(42), []string{"JSON", "String"}},
		{"jsonb empty object", map[string]any{}, []string{"JSON", "String"}},
		{"jsonb nil object", map[string]any(nil), []string{"Nullable(String)"}},
		{"finite infinity modifier", pgtype.Finite, []string{"String"}},
		{"time in a zone whose name is a file path", ts.In(withName(t, istanbul, "/usr/share/zoneinfo/Europe/Istanbul")), timeTypes},
	}
}

// withName returns loc under another name, as time.Local is named after
// TZ when TZ is an absolute path.
func withName(t *testing.T, loc *time.Location, name string) *time.Location {
	t.Helper()
	if tz, err := os.ReadFile(filepath.Join("/usr/share/zoneinfo", loc.String())); err == nil {
		renamed, err := time.LoadLocationFromTZData(name, tz)
		require.NoError(t, err)
		return renamed
	}
	goroot, err := exec.Command("go", "env", "GOROOT").Output()
	require.NoError(t, err, "no system zoneinfo and no go toolchain to find zone data")
	data, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(goroot)), "lib", "time", "zoneinfo.zip"))
	require.NoError(t, err)
	renamed, ok := loadFromZip(data, loc.String(), name)
	require.True(t, ok, "cannot load zone data to rename %s", loc)
	return renamed
}

func loadFromZip(zipData []byte, zone, name string) (*time.Location, bool) {
	r, err := zip.NewReader(bytes.NewReader(zipData), int64(len(zipData)))
	if err != nil {
		return nil, false
	}
	f, err := r.Open(zone)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	tz, err := io.ReadAll(f)
	if err != nil {
		return nil, false
	}
	loc, err := time.LoadLocationFromTZData(name, tz)
	return loc, err == nil
}

func TestZoneNameForEncoding(t *testing.T) {
	assert.Equal(t, "Europe/Istanbul", zoneNameForEncoding("Europe/Istanbul"))
	assert.Equal(t, "UTC", zoneNameForEncoding("UTC"))
	assert.Equal(t, "Local", zoneNameForEncoding("Local"))
	assert.Equal(t, "Etc/GMT+3", zoneNameForEncoding("Etc/GMT+3"))
	assert.Equal(t, "", zoneNameForEncoding("/usr/share/zoneinfo/Europe/Istanbul"))
	assert.Equal(t, "", zoneNameForEncoding("my zone"))
	assert.Equal(t, "", zoneNameForEncoding("a.b"))
	assert.Equal(t, "", zoneNameForEncoding(strings.Repeat("A", maxZoneNameBytes+1)))
}

func TestEncodeValue_TimeWithUnsupportedAbbreviation(t *testing.T) {
	_, err := encodeValue(time.Date(2024, 1, 1, 0, 0, 0, 0, time.FixedZone("my zone", 3600)), 0)
	assert.ErrorIs(t, err, ErrUnsupportedValue)
}

func TestLoadLocation_CachesOnlySuccess(t *testing.T) {
	name := "Nowhere/Unknown_" + strconv.Itoa(int(time.Now().UnixNano()%1e6))
	assert.Nil(t, loadLocation(name))
	_, cached := locationCache.Load(name)
	assert.False(t, cached, "a failed lookup must not grow the cache")

	assert.NotNil(t, loadLocation("Europe/Istanbul"))
	_, cached = locationCache.Load("Europe/Istanbul")
	assert.True(t, cached)
}

func TestValueRoundTrip_BigIntIsNotShared(t *testing.T) {
	orig := mustNumeric(t, "123.45")
	got := roundTripValue(t, orig).(pgtype.Numeric)
	got.Int.SetInt64(0)
	assert.Equal(t, "12345", orig.Int.String(), "decoded value must not alias the original")
	assert.Equal(t, 0, new(big.Int).Cmp(got.Int))
}

func TestEncodeValue_Unsupported(t *testing.T) {
	deep := any(int64(1))
	for range maxValueDepth + 1 {
		deep = []any{deep}
	}

	tests := []struct {
		name  string
		value any
	}{
		{"struct", struct{ A int }{1}},
		{"geometry type", pgtype.Point{Valid: true}},
		{"range type", pgtype.Range[any]{Valid: true}},
		{"pointer", strPtr("x")},
		{"typed nil pointer", (*pgtype.Numeric)(nil)},
		{"map with non-string keys", map[int]string{1: "a"}},
		{"typed slice", []int32{1, 2}},
		{"invalid UTF-8 key in JSON object", map[string]any{"a\xff": int64(1)}},
		{"invalid UTF-8 in hstore value", pgtype.Hstore{"k": strPtr("\xff")}},
		{"unsupported value inside array", []any{int64(1), struct{}{}}},
		{"unsupported value inside object", map[string]any{"a": complex(1, 2)}},
		{"nesting too deep", deep},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := encodeValue(tt.value, 0)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrUnsupportedValue)
		})
	}
}

func TestDecodeValue_Malicious(t *testing.T) {
	deep := `["i64","1"]`
	for range maxValueDepth + 1 {
		deep = `["arr",[` + deep + `]]`
	}

	tests := []struct {
		name string
		raw  string
	}{
		{"not an array", `{"t":"s"}`},
		{"empty array", `[]`},
		{"unknown tag", `["evil","x"]`},
		{"missing payload", `["s"]`},
		{"extra element", `["s","a","b"]`},
		{"null tag with payload", `["z",1]`},
		{"int8 out of range", `["i8","300"]`},
		{"uint64 negative", `["u64","-1"]`},
		{"int not a number", `["i64","1e3"]`},
		{"int as JSON number", `["i64",5]`},
		{"int with spaces", `["i64"," 5"]`},
		{"float not a number", `["f64","abc"]`},
		{"bool as string", `["b","true"]`},
		{"bad base64", `["x","***"]`},
		{"bad base64 string", `["sb","***"]`},
		{"uuid wrong length", `["uuid","abcd"]`},
		{"uuid not hex", `["a16","zz000000000000000000000000000000"]`},
		{"time unknown field", `["t",{"s":0,"n":0,"o":0,"z":"UTC","a":"UTC","x":1}]`},
		{"time nanos out of range", `["t",{"s":0,"n":1000000000,"o":0,"z":"UTC","a":"UTC"}]`},
		{"time negative nanos", `["t",{"s":0,"n":-1,"o":0,"z":"UTC","a":"UTC"}]`},
		{"time offset out of range", `["t",{"s":0,"n":0,"o":90000,"z":"","a":""}]`},
		{"time zone path traversal", `["t",{"s":0,"n":0,"o":0,"z":"../../../etc/passwd","a":""}]`},
		{"time absolute zone path", `["t",{"s":0,"n":0,"o":0,"z":"/etc/localtime","a":""}]`},
		{"time abbreviation with control chars", `["t",{"s":0,"n":0,"o":0,"z":"","a":"\u0000x"}]`},
		{"numeric int not decimal", `["num",{"i":"0x1f","e":0,"nan":false,"inf":0,"v":true}]`},
		{"numeric bad infinity modifier", `["num",{"i":"1","e":0,"nan":false,"inf":7,"v":true}]`},
		{"decimal coefficient not a number", `["dec",{"c":"abc","e":0}]`},
		{"infinity modifier out of range", `["inf",5]`},
		{"infinity modifier not a number", `["inf","x"]`},
		{"ip invalid", `["ip","999.1.1.1"]`},
		{"prefix invalid", `["pfx","10.0.0.0/99"]`},
		{"net.IP wrong length", `["nip","AQID"]`},
		{"macaddr too long", `["mac","` + strings.Repeat("AA", 30) + `"]`},
		{"array payload not an array", `["arr","x"]`},
		{"object payload not an object", `["obj",[1]]`},
		{"invalid element inside array", `["arr",[["i8","999"]]]`},
		{"invalid element inside object", `["obj",{"a":["u8","-1"]}]`},
		{"nesting too deep", deep},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeValue(json.RawMessage(tt.raw), 0)
			require.Error(t, err)
		})
	}
}

func TestDecodeValue_ErrorDoesNotLeakPayload(t *testing.T) {
	const secret = "4111111111111111-SECRET"
	for _, raw := range []string{
		`["i64","` + secret + `"]`,
		`["f64","` + secret + `"]`,
		`["ip","` + secret + `"]`,
		`["dec",{"c":"` + secret + `","e":0}]`,
		`["num",{"i":"` + secret + `","e":0,"nan":false,"inf":0,"v":true}]`,
		`["uuid","` + secret + `"]`,
		`["` + secret + `"]`,
		`["` + secret + `",1]`,
		`["` + secret + `",1,2]`,
	} {
		_, err := decodeValue(json.RawMessage(raw), 0)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "4111111111111111", "error for %s leaks the value", raw[:6])
	}
}
