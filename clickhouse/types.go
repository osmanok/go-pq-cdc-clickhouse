package clickhouse

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/shopspring/decimal"
)

var (
	minCHDate   = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	maxCHDate   = time.Date(2149, 6, 6, 0, 0, 0, 0, time.UTC)
	minCHDate32 = time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
	maxCHDate32 = time.Date(2299, 12, 31, 0, 0, 0, 0, time.UTC)
)

// ConvertValue converts a decoded PostgreSQL value from go-pq-cdc into a Go value
// compatible with clickhouse-go/v2 for the target ClickHouse column type.
func ConvertValue(val any, chType string, isDelete bool, nullPolicy config.NullPolicy) (any, error) {
	baseType, nullable := UnwrapColumnType(chType)

	if isNilValue(val) {
		if strings.HasPrefix(baseType, "Array(") {
			return emptyTypedSlice(baseType)
		}
		if nullable {
			return nil, nil
		}
		if isDelete || nullPolicy == config.NullPolicyDefault {
			return ZeroValue(baseType)
		}
		return nil, fmt.Errorf("null value for non-nullable ClickHouse column type %q", chType)
	}

	switch {
	case strings.HasPrefix(baseType, "Array(") && strings.HasSuffix(baseType, ")"):
		elemType := strings.TrimSpace(baseType[len("Array(") : len(baseType)-1])
		return convertArray(val, elemType, isDelete, nullPolicy)
	case baseType == "Int8":
		return toInt8(val)
	case baseType == "Int16":
		return toInt16(val)
	case baseType == "Int32":
		return toInt32(val)
	case baseType == "Int64":
		return toInt64(val)
	case baseType == "UInt8":
		return toUInt8(val)
	case baseType == "UInt16":
		return toUInt16(val)
	case baseType == "UInt32":
		return toUInt32(val)
	case baseType == "UInt64":
		return toUInt64(val)
	case baseType == "Float32":
		return toFloat32(val)
	case baseType == "Float64":
		return toFloat64(val)
	case baseType == "Bool":
		return toBool(val)
	case strings.HasPrefix(baseType, "Decimal"):
		return toDecimal(val)
	case baseType == "UUID":
		return toUUID(val)
	case baseType == "Date":
		return toDate(val, minCHDate, maxCHDate)
	case baseType == "Date32":
		return toDate(val, minCHDate32, maxCHDate32)
	case baseType == "DateTime" || strings.HasPrefix(baseType, "DateTime("):
		return toDateTime(val)
	case strings.HasPrefix(baseType, "DateTime64"):
		return toDateTime(val)
	case baseType == "IPv4":
		return toIP(val, true)
	case baseType == "IPv6":
		return toIP(val, false)
	case baseType == "String" || strings.HasPrefix(baseType, "FixedString(") ||
		strings.HasPrefix(baseType, "Enum8(") || strings.HasPrefix(baseType, "Enum16("):
		return toString(val)
	case baseType == "JSON" || strings.HasPrefix(baseType, "Object("):
		return toJSONValue(val)
	default:
		// Pass through unknown/custom ClickHouse types cleanly if stringable or raw.
		return val, nil
	}
}

// ZeroValue returns a ClickHouse-compatible zero value for non-nullable columns.
func ZeroValue(chType string) (any, error) {
	baseType, nullable := UnwrapColumnType(chType)
	if nullable {
		return nil, nil
	}

	switch {
	case strings.HasPrefix(baseType, "Array(") && strings.HasSuffix(baseType, ")"):
		return emptyTypedSlice(baseType)
	case baseType == "Int8":
		return int8(0), nil
	case baseType == "Int16":
		return int16(0), nil
	case baseType == "Int32":
		return int32(0), nil
	case baseType == "Int64":
		return int64(0), nil
	case baseType == "UInt8":
		return uint8(0), nil
	case baseType == "UInt16":
		return uint16(0), nil
	case baseType == "UInt32":
		return uint32(0), nil
	case baseType == "UInt64":
		return uint64(0), nil
	case baseType == "Float32":
		return float32(0), nil
	case baseType == "Float64":
		return float64(0), nil
	case baseType == "Bool":
		return false, nil
	case strings.HasPrefix(baseType, "Decimal"):
		return decimal.Zero, nil
	case baseType == "UUID":
		return uuid.Nil, nil
	case baseType == "Date":
		return minCHDate, nil
	case baseType == "Date32":
		return minCHDate, nil
	case baseType == "DateTime" || strings.HasPrefix(baseType, "DateTime(") || strings.HasPrefix(baseType, "DateTime64"):
		return time.Unix(0, 0).UTC(), nil
	case baseType == "IPv4":
		return net.IPv4zero.To4(), nil
	case baseType == "IPv6":
		return net.IPv6zero, nil
	case baseType == "String" || strings.HasPrefix(baseType, "FixedString(") ||
		strings.HasPrefix(baseType, "Enum8(") || strings.HasPrefix(baseType, "Enum16("):
		return "", nil
	case baseType == "JSON" || strings.HasPrefix(baseType, "Object("):
		return "{}", nil
	default:
		return nil, nil
	}
}

func isNilValue(val any) bool {
	if val == nil {
		return true
	}
	switch v := val.(type) {
	case pgtype.Numeric:
		return !v.Valid
	case *pgtype.Numeric:
		return v == nil || !v.Valid
	case pgtype.Date:
		return !v.Valid
	case *pgtype.Date:
		return v == nil || !v.Valid
	case pgtype.Timestamp:
		return !v.Valid
	case *pgtype.Timestamp:
		return v == nil || !v.Valid
	case pgtype.Timestamptz:
		return !v.Valid
	case *pgtype.Timestamptz:
		return v == nil || !v.Valid
	case pgtype.Time:
		return !v.Valid
	case *pgtype.Time:
		return v == nil || !v.Valid
	case pgtype.Interval:
		return !v.Valid
	case *pgtype.Interval:
		return v == nil || !v.Valid
	case pgtype.UUID:
		return !v.Valid
	case *pgtype.UUID:
		return v == nil || !v.Valid
	}
	rv := reflect.ValueOf(val)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

func toInt8(val any) (int8, error) {
	v, err := toInt64(val)
	if err != nil {
		return 0, err
	}
	if v < math.MinInt8 || v > math.MaxInt8 {
		return 0, fmt.Errorf("value %d overflows Int8", v)
	}
	return int8(v), nil
}

func toInt16(val any) (int16, error) {
	v, err := toInt64(val)
	if err != nil {
		return 0, err
	}
	if v < math.MinInt16 || v > math.MaxInt16 {
		return 0, fmt.Errorf("value %d overflows Int16", v)
	}
	return int16(v), nil
}

func toInt32(val any) (int32, error) {
	v, err := toInt64(val)
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, fmt.Errorf("value %d overflows Int32", v)
	}
	return int32(v), nil
}

func toInt64(val any) (int64, error) {
	switch v := val.(type) {
	case int:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, fmt.Errorf("value %d overflows Int64", v)
		}
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint64:
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("value %d overflows Int64", v)
		}
		return int64(v), nil
	case float32:
		return int64(v), nil
	case float64:
		return int64(v), nil
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	case pgtype.Numeric:
		d, err := pgNumericToDecimal(v)
		if err != nil {
			return 0, err
		}
		return d.IntPart(), nil
	case pgtype.Int8:
		if !v.Valid {
			return 0, nil
		}
		return v.Int64, nil
	case pgtype.Int4:
		if !v.Valid {
			return 0, nil
		}
		return int64(v.Int32), nil
	case pgtype.Int2:
		if !v.Valid {
			return 0, nil
		}
		return int64(v.Int16), nil
	default:
		return 0, fmt.Errorf("cannot convert %T to Int64", val)
	}
}

func toUInt8(val any) (uint8, error) {
	if b, ok := val.(bool); ok {
		if b {
			return 1, nil
		}
		return 0, nil
	}
	v, err := toUInt64(val)
	if err != nil {
		return 0, err
	}
	if v > math.MaxUint8 {
		return 0, fmt.Errorf("value %d overflows UInt8", v)
	}
	return uint8(v), nil
}

func toUInt16(val any) (uint16, error) {
	v, err := toUInt64(val)
	if err != nil {
		return 0, err
	}
	if v > math.MaxUint16 {
		return 0, fmt.Errorf("value %d overflows UInt16", v)
	}
	return uint16(v), nil
}

func toUInt32(val any) (uint32, error) {
	v, err := toUInt64(val)
	if err != nil {
		return 0, err
	}
	if v > math.MaxUint32 {
		return 0, fmt.Errorf("value %d overflows UInt32", v)
	}
	return uint32(v), nil
}

func toUInt64(val any) (uint64, error) {
	switch v := val.(type) {
	case uint:
		return uint64(v), nil
	case uint8:
		return uint64(v), nil
	case uint16:
		return uint64(v), nil
	case uint32:
		return uint64(v), nil
	case uint64:
		return v, nil
	case int:
		if v < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to unsigned", v)
		}
		return uint64(v), nil
	case int8:
		if v < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to unsigned", v)
		}
		return uint64(v), nil
	case int16:
		if v < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to unsigned", v)
		}
		return uint64(v), nil
	case int32:
		if v < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to unsigned", v)
		}
		return uint64(v), nil
	case int64:
		if v < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to unsigned", v)
		}
		return uint64(v), nil
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	case string:
		return strconv.ParseUint(strings.TrimSpace(v), 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to UInt64", val)
	}
}

func toFloat32(val any) (float32, error) {
	f, err := toFloat64(val)
	if err != nil {
		return 0, err
	}
	return float32(f), nil
}

func toFloat64(val any) (float64, error) {
	switch v := val.(type) {
	case float32:
		return float64(v), nil
	case float64:
		return v, nil
	case int:
		return float64(v), nil
	case int8:
		return float64(v), nil
	case int16:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case uint8:
		return float64(v), nil
	case uint16:
		return float64(v), nil
	case uint32:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(v), 64)
	case decimal.Decimal:
		return v.InexactFloat64(), nil
	case pgtype.Numeric:
		if v.NaN {
			return math.NaN(), nil
		}
		if v.InfinityModifier == pgtype.Infinity {
			return math.Inf(1), nil
		}
		if v.InfinityModifier == pgtype.NegativeInfinity {
			return math.Inf(-1), nil
		}
		d, err := pgNumericToDecimal(v)
		if err != nil {
			return 0, err
		}
		return d.InexactFloat64(), nil
	case *pgtype.Numeric:
		if v == nil {
			return 0, nil
		}
		return toFloat64(*v)
	default:
		return 0, fmt.Errorf("cannot convert %T to Float64", val)
	}
}

func toBool(val any) (bool, error) {
	switch v := val.(type) {
	case bool:
		return v, nil
	case int:
		return v != 0, nil
	case int8:
		return v != 0, nil
	case int16:
		return v != 0, nil
	case int32:
		return v != 0, nil
	case int64:
		return v != 0, nil
	case uint8:
		return v != 0, nil
	case string:
		return strconv.ParseBool(strings.TrimSpace(v))
	default:
		return false, fmt.Errorf("cannot convert %T to Bool", val)
	}
}

func pgNumericToDecimal(n pgtype.Numeric) (decimal.Decimal, error) {
	if !n.Valid {
		return decimal.Zero, errors.New("invalid pgtype.Numeric")
	}
	if n.NaN {
		return decimal.Zero, errors.New("pgtype.Numeric NaN cannot be stored in ClickHouse Decimal")
	}
	if n.InfinityModifier != pgtype.Finite {
		return decimal.Zero, errors.New("pgtype.Numeric Infinity cannot be stored in ClickHouse Decimal")
	}
	if n.Int == nil {
		return decimal.Zero, nil
	}
	return decimal.NewFromBigInt(new(big.Int).Set(n.Int), n.Exp), nil
}

func pgNumericToString(n pgtype.Numeric) string {
	if n.NaN {
		return "NaN"
	}
	if n.InfinityModifier == pgtype.Infinity {
		return "Infinity"
	}
	if n.InfinityModifier == pgtype.NegativeInfinity {
		return "-Infinity"
	}
	if n.Int == nil {
		return "0"
	}
	return decimal.NewFromBigInt(new(big.Int).Set(n.Int), n.Exp).String()
}

func toDecimal(val any) (decimal.Decimal, error) {
	switch v := val.(type) {
	case decimal.Decimal:
		return v, nil
	case *decimal.Decimal:
		if v == nil {
			return decimal.Zero, nil
		}
		return *v, nil
	case pgtype.Numeric:
		return pgNumericToDecimal(v)
	case *pgtype.Numeric:
		if v == nil {
			return decimal.Zero, nil
		}
		return pgNumericToDecimal(*v)
	case string:
		return decimal.NewFromString(strings.TrimSpace(v))
	case int:
		return decimal.NewFromInt(int64(v)), nil
	case int8:
		return decimal.NewFromInt(int64(v)), nil
	case int16:
		return decimal.NewFromInt(int64(v)), nil
	case int32:
		return decimal.NewFromInt(int64(v)), nil
	case int64:
		return decimal.NewFromInt(v), nil
	case uint64:
		return decimal.NewFromBigInt(new(big.Int).SetUint64(v), 0), nil
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			// decimal.NewFromFloat32 panics on these.
			return decimal.Zero, errors.New("NaN or infinite float cannot be converted to Decimal")
		}
		return decimal.NewFromFloat32(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			// decimal.NewFromFloat panics on these.
			return decimal.Zero, errors.New("NaN or infinite float cannot be converted to Decimal")
		}
		return decimal.NewFromFloat(v), nil
	default:
		return decimal.Zero, fmt.Errorf("cannot convert %T to Decimal", val)
	}
}

func toUUID(val any) (uuid.UUID, error) {
	switch v := val.(type) {
	case uuid.UUID:
		return v, nil
	case [16]byte:
		return uuid.UUID(v), nil
	case []byte:
		if len(v) == 16 {
			var u uuid.UUID
			copy(u[:], v)
			return u, nil
		}
		return uuid.ParseBytes(v)
	case string:
		return uuid.Parse(strings.TrimSpace(v))
	case pgtype.UUID:
		return uuid.UUID(v.Bytes), nil
	case *pgtype.UUID:
		if v == nil {
			return uuid.Nil, nil
		}
		return uuid.UUID(v.Bytes), nil
	default:
		return uuid.Nil, fmt.Errorf("cannot convert %T to UUID", val)
	}
}

func toDate(val any, minDate, maxDate time.Time) (time.Time, error) {
	var t time.Time
	switch v := val.(type) {
	case time.Time:
		t = v
	case *time.Time:
		if v != nil {
			t = *v
		}
	case pgtype.Date:
		if v.InfinityModifier != pgtype.Finite {
			return time.Time{}, errors.New("postgresql infinity date is outside ClickHouse Date/Date32 range")
		}
		t = v.Time
	case *pgtype.Date:
		if v != nil {
			return toDate(*v, minDate, maxDate)
		}
	case string:
		parsed, err := parseTimeString(v)
		if err != nil {
			return time.Time{}, err
		}
		t = parsed
	default:
		return time.Time{}, fmt.Errorf("cannot convert %T to Date/Date32", val)
	}

	d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	if d.Before(minDate) || d.After(maxDate) {
		return time.Time{}, fmt.Errorf("date %s is outside ClickHouse supported range [%s, %s]",
			d.Format(time.DateOnly), minDate.Format(time.DateOnly), maxDate.Format(time.DateOnly))
	}
	return d, nil
}

func toDateTime(val any) (time.Time, error) {
	switch v := val.(type) {
	case time.Time:
		return v.UTC(), nil
	case *time.Time:
		if v == nil {
			return time.Time{}, nil
		}
		return v.UTC(), nil
	case pgtype.Timestamp:
		if v.InfinityModifier != pgtype.Finite {
			return time.Time{}, errors.New("postgresql infinity timestamp is not supported in ClickHouse DateTime")
		}
		return v.Time.UTC(), nil
	case pgtype.Timestamptz:
		if v.InfinityModifier != pgtype.Finite {
			return time.Time{}, errors.New("postgresql infinity timestamptz is not supported in ClickHouse DateTime")
		}
		return v.Time.UTC(), nil
	case pgtype.Date:
		if v.InfinityModifier != pgtype.Finite {
			return time.Time{}, errors.New("postgresql infinity date is not supported in ClickHouse DateTime")
		}
		return v.Time.UTC(), nil
	case string:
		parsed, err := parseTimeString(v)
		if err != nil {
			return time.Time{}, err
		}
		return parsed.UTC(), nil
	default:
		return time.Time{}, fmt.Errorf("cannot convert %T to DateTime", val)
	}
}

func parseTimeString(s string) (time.Time, error) {
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		time.DateOnly,
	}
	trimmed := strings.TrimSpace(s)
	for _, layout := range layouts {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse time string %q", s)
}

func toIP(val any, v4 bool) (net.IP, error) {
	var addr netip.Addr
	switch v := val.(type) {
	case netip.Addr:
		addr = v
	case *netip.Addr:
		if v != nil {
			addr = *v
		}
	case netip.Prefix:
		addr = v.Addr()
	case *netip.Prefix:
		if v != nil {
			addr = v.Addr()
		}
	case net.IP:
		if v4 {
			ip4 := v.To4()
			if ip4 == nil {
				return nil, fmt.Errorf("cannot convert non-IPv4 address %s to IPv4", v.String())
			}
			return ip4, nil
		}
		return v.To16(), nil
	case string:
		s := strings.TrimSpace(v)
		if strings.Contains(s, "/") {
			p, err := netip.ParsePrefix(s)
			if err != nil {
				return nil, fmt.Errorf("parse ip prefix %q: %w", s, err)
			}
			addr = p.Addr()
		} else {
			a, err := netip.ParseAddr(s)
			if err != nil {
				return nil, fmt.Errorf("parse ip %q: %w", s, err)
			}
			addr = a
		}
	default:
		return nil, fmt.Errorf("cannot convert %T to IP", val)
	}

	if !addr.IsValid() {
		if v4 {
			return net.IPv4zero.To4(), nil
		}
		return net.IPv6zero, nil
	}

	if v4 {
		unmapped := addr.Unmap()
		if !unmapped.Is4() {
			return nil, fmt.Errorf("address %s is not an IPv4 address", addr.String())
		}
		b := unmapped.As4()
		return net.IP(b[:]), nil
	}

	b := addr.As16()
	return net.IP(b[:]), nil
}

func toString(val any) (string, error) {
	switch v := val.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case [16]byte:
		return uuid.UUID(v).String(), nil
	case uuid.UUID:
		return v.String(), nil
	case pgtype.UUID:
		return uuid.UUID(v.Bytes).String(), nil
	case pgtype.Numeric:
		return pgNumericToString(v), nil
	case *pgtype.Numeric:
		if v == nil {
			return "", nil
		}
		return pgNumericToString(*v), nil
	case pgtype.Time:
		return formatPGTime(v.Microseconds), nil
	case *pgtype.Time:
		if v == nil {
			return "", nil
		}
		return formatPGTime(v.Microseconds), nil
	case pgtype.Interval:
		return formatPGInterval(v), nil
	case *pgtype.Interval:
		if v == nil {
			return "", nil
		}
		return formatPGInterval(*v), nil
	case netip.Addr:
		return v.String(), nil
	case netip.Prefix:
		return v.String(), nil
	case net.IP:
		return v.String(), nil
	case bool:
		return strconv.FormatBool(v), nil
	case int:
		return strconv.Itoa(v), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case uint:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano), nil
	case decimal.Decimal:
		return v.String(), nil
	case fmt.Stringer:
		return v.String(), nil
	case map[string]any, []any:
		b, err := json.Marshal(v)
		if err != nil {
			return "", fmt.Errorf("marshal json value: %w", err)
		}
		return string(b), nil
	default:
		// Fallback JSON encoding for structured types (e.g. JSONB decoded slices/structs)
		rv := reflect.ValueOf(val)
		if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Map || rv.Kind() == reflect.Struct {
			b, err := json.Marshal(val)
			if err != nil {
				return "", fmt.Errorf("marshal %T to json string: %w", val, err)
			}
			return string(b), nil
		}
		return fmt.Sprintf("%v", val), nil
	}
}

func toJSONValue(val any) (any, error) {
	switch v := val.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case map[string]any:
		return v, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("marshal %T to JSON: %w", val, err)
		}
		return string(b), nil
	}
}

func formatPGTime(micros int64) string {
	const microsPerSec = 1_000_000
	totalSec := micros / microsPerSec
	remMicros := micros % microsPerSec
	hours := totalSec / 3600
	mins := (totalSec % 3600) / 60
	secs := totalSec % 60
	return fmt.Sprintf("%02d:%02d:%02d.%06d", hours, mins, secs, remMicros)
}

func formatPGInterval(iv pgtype.Interval) string {
	var b strings.Builder
	b.WriteByte('P')
	years := iv.Months / 12
	months := iv.Months % 12
	if years != 0 {
		fmt.Fprintf(&b, "%dY", years)
	}
	if months != 0 {
		fmt.Fprintf(&b, "%dM", months)
	}
	if iv.Days != 0 {
		fmt.Fprintf(&b, "%dD", iv.Days)
	}
	if iv.Microseconds != 0 || (years == 0 && months == 0 && iv.Days == 0) {
		b.WriteByte('T')
		secs := float64(iv.Microseconds) / 1_000_000.0
		fmt.Fprintf(&b, "%gS", secs)
	}
	return b.String()
}

func emptyTypedSlice(arrayCHType string) (any, error) {
	elemType := strings.TrimSpace(arrayCHType[len("Array(") : len(arrayCHType)-1])
	goType, err := goTypeForClickHouse(elemType)
	if err != nil {
		return []any{}, nil
	}
	return reflect.MakeSlice(reflect.SliceOf(goType), 0, 0).Interface(), nil
}

func convertArray(val any, elemType string, isDelete bool, nullPolicy config.NullPolicy) (any, error) {
	rv := reflect.ValueOf(val)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, fmt.Errorf("cannot convert non-slice %T to Array(%s)", val, elemType)
	}

	targetElemGoType, err := goTypeForClickHouse(elemType)
	if err != nil {
		return nil, err
	}

	sliceType := reflect.SliceOf(targetElemGoType)
	out := reflect.MakeSlice(sliceType, rv.Len(), rv.Len())

	_, elemNullable := UnwrapColumnType(elemType)

	for i := 0; i < rv.Len(); i++ {
		rawElem := rv.Index(i).Interface()
		converted, cErr := ConvertValue(rawElem, elemType, isDelete, nullPolicy)
		if cErr != nil {
			return nil, fmt.Errorf("array element[%d]: %w", i, cErr)
		}
		if converted == nil {
			if elemNullable {
				// Leave zero pointer value (nil *T)
				continue
			}
			z, zErr := ZeroValue(elemType)
			if zErr != nil {
				return nil, zErr
			}
			converted = z
		}

		cv := reflect.ValueOf(converted)
		if elemNullable && targetElemGoType.Kind() == reflect.Pointer && cv.Kind() != reflect.Pointer {
			ptr := reflect.New(targetElemGoType.Elem())
			if cv.Type().AssignableTo(targetElemGoType.Elem()) {
				ptr.Elem().Set(cv)
				out.Index(i).Set(ptr)
				continue
			}
		}
		if cv.Type().AssignableTo(targetElemGoType) {
			out.Index(i).Set(cv)
		} else if cv.Type().ConvertibleTo(targetElemGoType) {
			out.Index(i).Set(cv.Convert(targetElemGoType))
		} else {
			return nil, fmt.Errorf("array element[%d] type %T not assignable to %s", i, converted, targetElemGoType)
		}
	}

	return out.Interface(), nil
}

func goTypeForClickHouse(chType string) (reflect.Type, error) {
	base, nullable := UnwrapColumnType(chType)
	var t reflect.Type
	switch {
	case strings.HasPrefix(base, "Array(") && strings.HasSuffix(base, ")"):
		inner := strings.TrimSpace(base[len("Array(") : len(base)-1])
		innerType, err := goTypeForClickHouse(inner)
		if err != nil {
			return nil, err
		}
		t = reflect.SliceOf(innerType)
	case base == "Int8":
		t = reflect.TypeOf(int8(0))
	case base == "Int16":
		t = reflect.TypeOf(int16(0))
	case base == "Int32":
		t = reflect.TypeOf(int32(0))
	case base == "Int64":
		t = reflect.TypeOf(int64(0))
	case base == "UInt8":
		t = reflect.TypeOf(uint8(0))
	case base == "UInt16":
		t = reflect.TypeOf(uint16(0))
	case base == "UInt32":
		t = reflect.TypeOf(uint32(0))
	case base == "UInt64":
		t = reflect.TypeOf(uint64(0))
	case base == "Float32":
		t = reflect.TypeOf(float32(0))
	case base == "Float64":
		t = reflect.TypeOf(float64(0))
	case base == "Bool":
		t = reflect.TypeOf(false)
	case strings.HasPrefix(base, "Decimal"):
		t = reflect.TypeOf(decimal.Zero)
	case base == "UUID":
		t = reflect.TypeOf(uuid.UUID{})
	case base == "Date" || base == "Date32" || base == "DateTime" ||
		strings.HasPrefix(base, "DateTime(") || strings.HasPrefix(base, "DateTime64"):
		t = reflect.TypeOf(time.Time{})
	case base == "IPv4" || base == "IPv6":
		t = reflect.TypeOf(net.IP{})
	case base == "String" || strings.HasPrefix(base, "FixedString(") ||
		strings.HasPrefix(base, "Enum8(") || strings.HasPrefix(base, "Enum16("):
		t = reflect.TypeOf("")
	default:
		t = reflect.TypeOf((*any)(nil)).Elem()
	}

	if nullable && t.Kind() != reflect.Slice && t.Kind() != reflect.Interface {
		return reflect.PointerTo(t), nil
	}
	return t, nil
}
