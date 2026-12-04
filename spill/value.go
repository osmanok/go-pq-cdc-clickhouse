package spill

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
)

// A value in a spilled row is a JSON array [tag] or [tag, payload]. The tag
// names the exact Go type, so a decoded value converts to the same ClickHouse
// value as the original. JSON alone would turn every number into a float64
// and lose the difference between, for example, a UUID and its bytes.
const (
	tagNull       = "z"    // nil
	tagBool       = "b"    // bool
	tagInt        = "i"    // int, payload decimal string
	tagInt8       = "i8"   // int8
	tagInt16      = "i16"  // int16
	tagInt32      = "i32"  // int32 (also PostgreSQL "char" as a rune)
	tagInt64      = "i64"  // int64
	tagUint       = "u"    // uint
	tagUint8      = "u8"   // uint8
	tagUint16     = "u16"  // uint16
	tagUint32     = "u32"  // uint32
	tagUint64     = "u64"  // uint64
	tagFloat32    = "f32"  // float32, payload shortest exact string; NaN and ±Inf allowed
	tagFloat64    = "f64"  // float64
	tagString     = "s"    // string that is valid UTF-8 and allowed in an SQS body
	tagStringB64  = "sb"   // any other string, payload base64 of its bytes
	tagBytes      = "x"    // []byte, payload base64 or null for a nil slice
	tagTime       = "t"    // time.Time
	tagInfinity   = "inf"  // pgtype.InfinityModifier
	tagNumeric    = "num"  // pgtype.Numeric
	tagDecimal    = "dec"  // decimal.Decimal
	tagUUID       = "uuid" // uuid.UUID, payload 32 hex digits
	tagBytes16    = "a16"  // [16]byte (pgx uuid), payload 32 hex digits
	tagPGUUID     = "pgu"  // pgtype.UUID
	tagPGTime     = "pgt"  // pgtype.Time
	tagInterval   = "ivl"  // pgtype.Interval
	tagDate       = "pgd"  // pgtype.Date
	tagTimestamp  = "pgts" // pgtype.Timestamp
	tagTimestampZ = "pgtz" // pgtype.Timestamptz
	tagAddr       = "ip"   // netip.Addr
	tagPrefix     = "pfx"  // netip.Prefix
	tagNetIP      = "nip"  // net.IP, payload base64 of the raw 4 or 16 bytes
	tagMAC        = "mac"  // net.HardwareAddr
	tagHstore     = "hs"   // pgtype.Hstore
	tagArray      = "arr"  // []any
	tagObject     = "obj"  // map[string]any (JSON objects)
)

// maxValueDepth bounds the nesting of arrays and objects, on encode and on decode.
const maxValueDepth = 32

const (
	maxNumericDigits = 200_000 // above PostgreSQL's numeric limit of 131072 + 16383 digits
	maxMACBytes      = 20
	maxZoneOffset    = 86_400
	maxZoneNameBytes = 64
)

var (
	// ErrUnsupportedValue is returned for a value the codec cannot carry
	// without changing it. Such a batch is not spilled.
	ErrUnsupportedValue = errors.New("value type is not supported by the spill codec")

	errBadValue = errors.New("invalid value")

	zoneNameRe = regexp.MustCompile(`^[A-Za-z0-9_+\-]+(/[A-Za-z0-9_+\-]+)*$`)
	zoneAbbrRe = regexp.MustCompile(`^[A-Za-z0-9_+\-:]{0,32}$`)

	locationCache sync.Map // zone name -> *time.Location; successful lookups only

	knownTags = func() map[string]struct{} {
		m := map[string]struct{}{}
		for _, t := range []string{
			tagNull, tagBool, tagInt, tagInt8, tagInt16, tagInt32, tagInt64,
			tagUint, tagUint8, tagUint16, tagUint32, tagUint64, tagFloat32, tagFloat64,
			tagString, tagStringB64, tagBytes, tagTime, tagInfinity, tagNumeric, tagDecimal,
			tagUUID, tagBytes16, tagPGUUID, tagPGTime, tagInterval, tagDate, tagTimestamp,
			tagTimestampZ, tagAddr, tagPrefix, tagNetIP, tagMAC, tagHstore, tagArray, tagObject,
		} {
			m[t] = struct{}{}
		}
		return m
	}()
)

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrUnsupportedValue}, args...)...)
}

// badValue reports a malformed value. It never includes the value itself:
// a decoded message holds customer data.
func badValue(tag, reason string) error {
	return fmt.Errorf("%w: %s: %s", errBadValue, tag, reason)
}

// sqsSafeString reports whether s can be sent as-is: valid UTF-8 without the
// noncharacters U+FFFE and U+FFFF, which SQS rejects. Control characters are
// fine because JSON escapes them.
func sqsSafeString(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	return !strings.ContainsRune(s, '￾') && !strings.ContainsRune(s, '￿')
}

type timePayload struct {
	Sec    int64  `json:"s"`
	Nsec   int64  `json:"n"`
	Offset int    `json:"o"`
	Zone   string `json:"z"`
	Abbr   string `json:"a"`
}

type numericPayload struct {
	Int      *string `json:"i"`
	Exp      int32   `json:"e"`
	NaN      bool    `json:"nan"`
	Infinity int8    `json:"inf"`
	Valid    bool    `json:"v"`
}

type decimalPayload struct {
	Coef string `json:"c"`
	Exp  int32  `json:"e"`
}

type pgUUIDPayload struct {
	Bytes string `json:"b"`
	Valid bool   `json:"v"`
}

type pgTimePayload struct {
	Micros int64 `json:"us"`
	Valid  bool  `json:"v"`
}

type intervalPayload struct {
	Micros int64 `json:"us"`
	Days   int32 `json:"d"`
	Months int32 `json:"m"`
	Valid  bool  `json:"v"`
}

type datePayload struct {
	Time     timePayload `json:"t"`
	Infinity int8        `json:"inf"`
	Valid    bool        `json:"v"`
}

// zoneNameForEncoding returns name when decode can look it up again, else "".
// time.Local is named after TZ when TZ is a file path; such a name is dropped
// and the time decodes to a fixed zone with the same offset and abbreviation.
func zoneNameForEncoding(name string) string {
	if name == "Local" || (len(name) <= maxZoneNameBytes && zoneNameRe.MatchString(name)) {
		return name
	}
	return ""
}

// encodeTime returns the payload of t. It refuses what decodeTime would
// refuse, so a spilled message always decodes.
func encodeTime(t time.Time) (timePayload, error) {
	abbr, offset := t.Zone()
	if !zoneAbbrRe.MatchString(abbr) {
		return timePayload{}, unsupported("time zone abbreviation is not carried by the codec")
	}
	if offset < -maxZoneOffset || offset > maxZoneOffset {
		return timePayload{}, unsupported("time zone offset of %d seconds", offset)
	}
	return timePayload{
		Sec:    t.Unix(),
		Nsec:   int64(t.Nanosecond()),
		Offset: offset,
		Zone:   zoneNameForEncoding(t.Location().String()),
		Abbr:   abbr,
	}, nil
}

func encodeDate(tag string, t time.Time, inf pgtype.InfinityModifier, valid bool) (any, error) {
	p, err := encodeTime(t)
	if err != nil {
		return nil, err
	}
	return []any{tag, datePayload{Time: p, Infinity: int8(inf), Valid: valid}}, nil
}

// encodeValue returns the tagged JSON form of v.
func encodeValue(v any, depth int) (any, error) {
	if depth > maxValueDepth {
		return nil, unsupported("nesting deeper than %d", maxValueDepth)
	}
	switch x := v.(type) {
	case nil:
		return []any{tagNull}, nil
	case bool:
		return []any{tagBool, x}, nil
	case int:
		return []any{tagInt, strconv.FormatInt(int64(x), 10)}, nil
	case int8:
		return []any{tagInt8, strconv.FormatInt(int64(x), 10)}, nil
	case int16:
		return []any{tagInt16, strconv.FormatInt(int64(x), 10)}, nil
	case int32:
		return []any{tagInt32, strconv.FormatInt(int64(x), 10)}, nil
	case int64:
		return []any{tagInt64, strconv.FormatInt(x, 10)}, nil
	case uint:
		return []any{tagUint, strconv.FormatUint(uint64(x), 10)}, nil
	case uint8:
		return []any{tagUint8, strconv.FormatUint(uint64(x), 10)}, nil
	case uint16:
		return []any{tagUint16, strconv.FormatUint(uint64(x), 10)}, nil
	case uint32:
		return []any{tagUint32, strconv.FormatUint(uint64(x), 10)}, nil
	case uint64:
		return []any{tagUint64, strconv.FormatUint(x, 10)}, nil
	case float32:
		return []any{tagFloat32, strconv.FormatFloat(float64(x), 'g', -1, 32)}, nil
	case float64:
		return []any{tagFloat64, strconv.FormatFloat(x, 'g', -1, 64)}, nil
	case string:
		if sqsSafeString(x) {
			return []any{tagString, x}, nil
		}
		return []any{tagStringB64, base64.StdEncoding.EncodeToString([]byte(x))}, nil
	case []byte:
		if x == nil {
			return []any{tagBytes, nil}, nil
		}
		return []any{tagBytes, base64.StdEncoding.EncodeToString(x)}, nil
	case time.Time:
		p, err := encodeTime(x)
		if err != nil {
			return nil, err
		}
		return []any{tagTime, p}, nil
	case pgtype.InfinityModifier:
		return []any{tagInfinity, int8(x)}, nil
	case pgtype.Numeric:
		p := numericPayload{Exp: x.Exp, NaN: x.NaN, Infinity: int8(x.InfinityModifier), Valid: x.Valid}
		if x.Int != nil {
			s := x.Int.String()
			p.Int = &s
		}
		return []any{tagNumeric, p}, nil
	case decimal.Decimal:
		return []any{tagDecimal, decimalPayload{Coef: x.Coefficient().String(), Exp: x.Exponent()}}, nil
	case uuid.UUID:
		return []any{tagUUID, hex.EncodeToString(x[:])}, nil
	case [16]byte:
		return []any{tagBytes16, hex.EncodeToString(x[:])}, nil
	case pgtype.UUID:
		return []any{tagPGUUID, pgUUIDPayload{Bytes: hex.EncodeToString(x.Bytes[:]), Valid: x.Valid}}, nil
	case pgtype.Time:
		return []any{tagPGTime, pgTimePayload{Micros: x.Microseconds, Valid: x.Valid}}, nil
	case pgtype.Interval:
		return []any{tagInterval, intervalPayload{Micros: x.Microseconds, Days: x.Days, Months: x.Months, Valid: x.Valid}}, nil
	case pgtype.Date:
		return encodeDate(tagDate, x.Time, x.InfinityModifier, x.Valid)
	case pgtype.Timestamp:
		return encodeDate(tagTimestamp, x.Time, x.InfinityModifier, x.Valid)
	case pgtype.Timestamptz:
		return encodeDate(tagTimestampZ, x.Time, x.InfinityModifier, x.Valid)
	case netip.Addr:
		b, err := x.MarshalText()
		if err != nil {
			return nil, unsupported("netip.Addr: %v", err)
		}
		return []any{tagAddr, string(b)}, nil
	case netip.Prefix:
		b, err := x.MarshalText()
		if err != nil {
			return nil, unsupported("netip.Prefix: %v", err)
		}
		return []any{tagPrefix, string(b)}, nil
	case net.IP:
		if x == nil {
			return []any{tagNetIP, nil}, nil
		}
		if len(x) != net.IPv4len && len(x) != net.IPv6len {
			return nil, unsupported("net.IP of %d bytes", len(x))
		}
		return []any{tagNetIP, base64.StdEncoding.EncodeToString(x)}, nil
	case net.HardwareAddr:
		if x == nil {
			return []any{tagMAC, nil}, nil
		}
		if len(x) > maxMACBytes {
			return nil, unsupported("net.HardwareAddr of %d bytes", len(x))
		}
		return []any{tagMAC, base64.StdEncoding.EncodeToString(x)}, nil
	case pgtype.Hstore:
		if x == nil {
			return []any{tagHstore, nil}, nil
		}
		for k, val := range x {
			if !sqsSafeString(k) || (val != nil && !sqsSafeString(*val)) {
				return nil, unsupported("hstore entry is not valid UTF-8")
			}
		}
		return []any{tagHstore, map[string]*string(x)}, nil
	case []any:
		if x == nil {
			return []any{tagArray, nil}, nil
		}
		out := make([]any, len(x))
		for i, elem := range x {
			enc, err := encodeValue(elem, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = enc
		}
		return []any{tagArray, out}, nil
	case map[string]any:
		if x == nil {
			return []any{tagObject, nil}, nil
		}
		out := make(map[string]any, len(x))
		for k, elem := range x {
			if !sqsSafeString(k) {
				return nil, unsupported("object key is not valid UTF-8")
			}
			enc, err := encodeValue(elem, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = enc
		}
		return []any{tagObject, out}, nil
	default:
		return nil, unsupported("%T", v)
	}
}

// strictUnmarshal decodes exactly one JSON value into v, refusing unknown
// fields and trailing data.
func strictUnmarshal(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}

func decodeTime(p timePayload) (time.Time, error) {
	if p.Nsec < 0 || p.Nsec > 999_999_999 {
		return time.Time{}, badValue(tagTime, "nanoseconds out of range")
	}
	if p.Offset < -maxZoneOffset || p.Offset > maxZoneOffset {
		return time.Time{}, badValue(tagTime, "zone offset out of range")
	}
	if !zoneAbbrRe.MatchString(p.Abbr) {
		return time.Time{}, badValue(tagTime, "invalid zone abbreviation")
	}
	if p.Zone != "" && zoneNameForEncoding(p.Zone) != p.Zone {
		return time.Time{}, badValue(tagTime, "invalid zone name")
	}

	base := time.Unix(p.Sec, p.Nsec)
	if p.Zone == "UTC" && p.Offset == 0 {
		return base.UTC(), nil
	}
	if p.Zone != "" && p.Zone != "Local" {
		if loc := loadLocation(p.Zone); loc != nil {
			t := base.In(loc)
			if abbr, off := t.Zone(); off == p.Offset && abbr == p.Abbr {
				return t, nil
			}
		}
	}
	// "Local" is the encoding host's zone and may differ here, and a zone
	// may be unknown or have other rules on this host: keep the instant and
	// the original offset.
	return base.In(time.FixedZone(p.Abbr, p.Offset)), nil
}

// loadLocation looks up a zone by name. Only successful lookups are cached,
// so names from untrusted messages cannot grow the cache.
func loadLocation(name string) *time.Location {
	if cached, ok := locationCache.Load(name); ok {
		return cached.(*time.Location)
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil
	}
	locationCache.Store(name, loc)
	return loc
}

func decodeInfinity(tag string, v int8) (pgtype.InfinityModifier, error) {
	m := pgtype.InfinityModifier(v)
	switch m {
	case pgtype.Finite, pgtype.Infinity, pgtype.NegativeInfinity:
		return m, nil
	default:
		return 0, badValue(tag, "invalid infinity modifier")
	}
}

func decodeHex16(tag, s string) ([16]byte, error) {
	var out [16]byte
	if len(s) != 32 {
		return out, badValue(tag, "want 32 hex digits")
	}
	if _, err := hex.Decode(out[:], []byte(s)); err != nil {
		return out, badValue(tag, "not hex")
	}
	return out, nil
}

// decodeBigInt parses a base-10 integer, refusing anything else (hex,
// underscores, signs other than one leading '-').
func decodeBigInt(tag, s string) (*big.Int, error) {
	if s == "" || len(s) > maxNumericDigits+1 {
		return nil, badValue(tag, "invalid integer length")
	}
	digits := strings.TrimPrefix(s, "-")
	if digits == "" {
		return nil, badValue(tag, "not a decimal integer")
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return nil, badValue(tag, "not a decimal integer")
		}
	}
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return nil, badValue(tag, "not a decimal integer")
	}
	return n, nil
}

func decodeDatePayload(tag string, raw []byte) (datePayload, time.Time, pgtype.InfinityModifier, error) {
	var p datePayload
	if err := strictUnmarshal(raw, &p); err != nil {
		return p, time.Time{}, 0, badValue(tag, "malformed payload")
	}
	t, err := decodeTime(p.Time)
	if err != nil {
		return p, time.Time{}, 0, err
	}
	inf, err := decodeInfinity(tag, p.Infinity)
	if err != nil {
		return p, time.Time{}, 0, err
	}
	return p, t, inf, nil
}

func parseSigned(tag, s string, bits int) (int64, error) {
	if !isPlainInteger(s, true) {
		return 0, badValue(tag, "not a decimal integer")
	}
	n, err := strconv.ParseInt(s, 10, bits)
	if err != nil {
		return 0, badValue(tag, "out of range")
	}
	return n, nil
}

func parseUnsigned(tag, s string, bits int) (uint64, error) {
	if !isPlainInteger(s, false) {
		return 0, badValue(tag, "not a decimal integer")
	}
	n, err := strconv.ParseUint(s, 10, bits)
	if err != nil {
		return 0, badValue(tag, "out of range")
	}
	return n, nil
}

func isPlainInteger(s string, signed bool) bool {
	if signed {
		s = strings.TrimPrefix(s, "-")
	}
	if s == "" || len(s) > 20 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseFloat(tag, s string, bits int) (float64, error) {
	switch s {
	case "NaN":
		return math.NaN(), nil
	case "+Inf":
		return math.Inf(1), nil
	case "-Inf":
		return math.Inf(-1), nil
	}
	if s == "" || len(s) > 32 || strings.ContainsAny(s, "_xXpPiInN") {
		return 0, badValue(tag, "not a number")
	}
	f, err := strconv.ParseFloat(s, bits)
	if err != nil {
		return 0, badValue(tag, "not a number")
	}
	return f, nil
}

// decodeValue parses a tagged value produced by encodeValue. raw is untrusted.
func decodeValue(raw json.RawMessage, depth int) (any, error) {
	if depth > maxValueDepth {
		return nil, badValue("value", "nesting too deep")
	}
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		return nil, badValue("value", "not a tagged array")
	}
	if len(parts) == 0 || len(parts) > 2 {
		return nil, badValue("value", "wrong number of elements")
	}
	var tag string
	if err := json.Unmarshal(parts[0], &tag); err != nil {
		return nil, badValue("value", "tag is not a string")
	}
	// The tag comes from the message: only a known tag may appear in an error.
	if _, known := knownTags[tag]; !known {
		return nil, badValue("value", "unknown tag")
	}
	if tag == tagNull {
		if len(parts) != 1 {
			return nil, badValue(tag, "unexpected payload")
		}
		return nil, nil
	}
	if len(parts) != 2 {
		return nil, badValue(tag, "missing payload")
	}
	payload := parts[1]
	isNull := bytes.Equal(bytes.TrimSpace(payload), []byte("null"))

	str := func() (string, error) {
		var s string
		if isNull {
			return "", badValue(tag, "payload is null")
		}
		if err := json.Unmarshal(payload, &s); err != nil {
			return "", badValue(tag, "payload is not a string")
		}
		return s, nil
	}
	b64 := func() ([]byte, error) {
		s, err := str()
		if err != nil {
			return nil, err
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, badValue(tag, "invalid base64")
		}
		return b, nil
	}

	switch tag {
	case tagBool:
		var b bool
		if isNull || json.Unmarshal(payload, &b) != nil {
			return nil, badValue(tag, "payload is not a boolean")
		}
		return b, nil
	case tagInt, tagInt8, tagInt16, tagInt32, tagInt64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		bits := map[string]int{tagInt: strconv.IntSize, tagInt8: 8, tagInt16: 16, tagInt32: 32, tagInt64: 64}[tag]
		n, err := parseSigned(tag, s, bits)
		if err != nil {
			return nil, err
		}
		switch tag {
		case tagInt:
			return int(n), nil
		case tagInt8:
			return int8(n), nil
		case tagInt16:
			return int16(n), nil
		case tagInt32:
			return int32(n), nil
		default:
			return n, nil
		}
	case tagUint, tagUint8, tagUint16, tagUint32, tagUint64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		bits := map[string]int{tagUint: strconv.IntSize, tagUint8: 8, tagUint16: 16, tagUint32: 32, tagUint64: 64}[tag]
		n, err := parseUnsigned(tag, s, bits)
		if err != nil {
			return nil, err
		}
		switch tag {
		case tagUint:
			return uint(n), nil
		case tagUint8:
			return uint8(n), nil
		case tagUint16:
			return uint16(n), nil
		case tagUint32:
			return uint32(n), nil
		default:
			return n, nil
		}
	case tagFloat32, tagFloat64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		if tag == tagFloat32 {
			f, err := parseFloat(tag, s, 32)
			return float32(f), err
		}
		return parseFloat(tag, s, 64)
	case tagString:
		return str()
	case tagStringB64:
		b, err := b64()
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case tagBytes:
		if isNull {
			return []byte(nil), nil
		}
		return b64()
	case tagTime:
		var p timePayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		return decodeTime(p)
	case tagInfinity:
		var v int8
		if isNull || json.Unmarshal(payload, &v) != nil {
			return nil, badValue(tag, "payload is not an integer")
		}
		return decodeInfinity(tag, v)
	case tagNumeric:
		var p numericPayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		inf, err := decodeInfinity(tag, p.Infinity)
		if err != nil {
			return nil, err
		}
		n := pgtype.Numeric{Exp: p.Exp, NaN: p.NaN, InfinityModifier: inf, Valid: p.Valid}
		if p.Int != nil {
			if n.Int, err = decodeBigInt(tag, *p.Int); err != nil {
				return nil, err
			}
		}
		return n, nil
	case tagDecimal:
		var p decimalPayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		coef, err := decodeBigInt(tag, p.Coef)
		if err != nil {
			return nil, err
		}
		return decimal.NewFromBigInt(coef, p.Exp), nil
	case tagUUID:
		s, err := str()
		if err != nil {
			return nil, err
		}
		b, err := decodeHex16(tag, s)
		return uuid.UUID(b), err
	case tagBytes16:
		s, err := str()
		if err != nil {
			return nil, err
		}
		return decodeHex16(tag, s)
	case tagPGUUID:
		var p pgUUIDPayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		b, err := decodeHex16(tag, p.Bytes)
		return pgtype.UUID{Bytes: b, Valid: p.Valid}, err
	case tagPGTime:
		var p pgTimePayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		return pgtype.Time{Microseconds: p.Micros, Valid: p.Valid}, nil
	case tagInterval:
		var p intervalPayload
		if isNull || strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		return pgtype.Interval{Microseconds: p.Micros, Days: p.Days, Months: p.Months, Valid: p.Valid}, nil
	case tagDate, tagTimestamp, tagTimestampZ:
		if isNull {
			return nil, badValue(tag, "payload is null")
		}
		p, t, inf, err := decodeDatePayload(tag, payload)
		if err != nil {
			return nil, err
		}
		switch tag {
		case tagDate:
			return pgtype.Date{Time: t, InfinityModifier: inf, Valid: p.Valid}, nil
		case tagTimestamp:
			return pgtype.Timestamp{Time: t, InfinityModifier: inf, Valid: p.Valid}, nil
		default:
			return pgtype.Timestamptz{Time: t, InfinityModifier: inf, Valid: p.Valid}, nil
		}
	case tagAddr:
		s, err := str()
		if err != nil {
			return nil, err
		}
		var a netip.Addr
		if err := a.UnmarshalText([]byte(s)); err != nil {
			return nil, badValue(tag, "invalid address")
		}
		return a, nil
	case tagPrefix:
		s, err := str()
		if err != nil {
			return nil, err
		}
		var p netip.Prefix
		if err := p.UnmarshalText([]byte(s)); err != nil {
			return nil, badValue(tag, "invalid prefix")
		}
		return p, nil
	case tagNetIP:
		if isNull {
			return net.IP(nil), nil
		}
		b, err := b64()
		if err != nil {
			return nil, err
		}
		if len(b) != net.IPv4len && len(b) != net.IPv6len {
			return nil, badValue(tag, "wrong length")
		}
		return net.IP(b), nil
	case tagMAC:
		if isNull {
			return net.HardwareAddr(nil), nil
		}
		b, err := b64()
		if err != nil {
			return nil, err
		}
		if len(b) > maxMACBytes {
			return nil, badValue(tag, "too long")
		}
		return net.HardwareAddr(b), nil
	case tagHstore:
		if isNull {
			return pgtype.Hstore(nil), nil
		}
		var m map[string]*string
		if err := json.Unmarshal(payload, &m); err != nil || m == nil {
			return nil, badValue(tag, "malformed payload")
		}
		return pgtype.Hstore(m), nil
	case tagArray:
		if isNull {
			return []any(nil), nil
		}
		var elems []json.RawMessage
		if err := json.Unmarshal(payload, &elems); err != nil || elems == nil {
			return nil, badValue(tag, "payload is not an array")
		}
		out := make([]any, len(elems))
		for i, e := range elems {
			v, err := decodeValue(e, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case tagObject:
		if isNull {
			return map[string]any(nil), nil
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
			return nil, badValue(tag, "payload is not an object")
		}
		out := make(map[string]any, len(fields))
		for k, e := range fields {
			v, err := decodeValue(e, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = v
		}
		return out, nil
	default:
		return nil, badValue("value", "unknown tag")
	}
}
