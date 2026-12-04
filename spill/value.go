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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
)

// A value is a JSON array [tag] or [tag, payload]. The tag names the exact Go
// type go-pq-cdc decoded, so a replayed value converts to the same
// ClickHouse value as the original. Plain JSON would turn int64, numeric and
// uuid values into something else.
//
// Only the types produced for the supported PostgreSQL columns are carried:
// uuid, text/varchar, integer, bigint, boolean, numeric, double precision,
// timestamp, date, time, json/jsonb and arrays of them. Any other value is
// ErrUnsupportedValue and its batch is not spilled.
const (
	tagNull    = "z"   // nil
	tagBool    = "b"   // bool
	tagInt32   = "i32" // int32, decimal string
	tagInt64   = "i64" // int64, decimal string
	tagFloat64 = "f64" // float64, shortest exact string; NaN and ±Inf allowed
	tagString  = "s"   // string that is valid UTF-8 and allowed in an SQS body
	tagStrB64  = "sb"  // any other string, base64 of its bytes
	tagUUID    = "a16" // [16]byte, 32 hex digits
	tagNumeric = "num" // pgtype.Numeric
	tagTime    = "t"   // time.Time in UTC, [unix seconds, nanoseconds]
	tagTimeDay = "pgt" // pgtype.Time, microseconds since midnight
	tagArray   = "arr" // []any
	tagObject  = "obj" // map[string]any
)

const (
	maxValueDepth    = 32
	maxNumericDigits = 200_000 // above PostgreSQL's numeric limit
	microsPerDay     = 86_400_000_000
)

var (
	// ErrUnsupportedValue is returned for a value the codec does not carry.
	ErrUnsupportedValue = errors.New("value type is not supported by the spill codec")

	errBadValue = errors.New("invalid value")
)

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsupportedValue, fmt.Sprintf(format, args...))
}

// badValue never includes the value: decoded messages hold customer data.
func badValue(tag, reason string) error {
	return fmt.Errorf("%w: %s: %s", errBadValue, tag, reason)
}

// sqsSafe reports whether s is valid UTF-8 without U+FFFE and U+FFFF, which
// SQS rejects. JSON escapes control characters.
func sqsSafe(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsAny(s, "￾￿")
}

type numericPayload struct {
	Int string `json:"i,omitempty"`
	Exp int32  `json:"e,omitempty"`
	NaN bool   `json:"nan,omitempty"`
	Inf int8   `json:"inf,omitempty"`
}

func encodeValue(v any, depth int) (any, error) {
	if depth > maxValueDepth {
		return nil, unsupported("nesting deeper than %d", maxValueDepth)
	}
	switch x := v.(type) {
	case nil:
		return []any{tagNull}, nil
	case bool:
		return []any{tagBool, x}, nil
	case int32:
		return []any{tagInt32, strconv.FormatInt(int64(x), 10)}, nil
	case int64:
		return []any{tagInt64, strconv.FormatInt(x, 10)}, nil
	case float64:
		return []any{tagFloat64, strconv.FormatFloat(x, 'g', -1, 64)}, nil
	case string:
		if sqsSafe(x) {
			return []any{tagString, x}, nil
		}
		return []any{tagStrB64, base64.StdEncoding.EncodeToString([]byte(x))}, nil
	case [16]byte:
		return []any{tagUUID, hex.EncodeToString(x[:])}, nil
	case pgtype.Numeric:
		switch {
		case !x.Valid:
			return nil, unsupported("invalid numeric")
		case x.NaN:
			return []any{tagNumeric, numericPayload{NaN: true}}, nil
		case x.InfinityModifier != pgtype.Finite:
			return []any{tagNumeric, numericPayload{Inf: int8(x.InfinityModifier)}}, nil
		case x.Int == nil:
			return nil, unsupported("numeric without digits")
		}
		return []any{tagNumeric, numericPayload{Int: x.Int.String(), Exp: x.Exp}}, nil
	case time.Time:
		// timestamp and date columns decode in UTC; anything else would
		// need its zone carried, which the supported columns never need.
		if x.Location() != time.UTC {
			return nil, unsupported("time.Time not in UTC")
		}
		return []any{tagTime, []int64{x.Unix(), int64(x.Nanosecond())}}, nil
	case pgtype.Time:
		if !x.Valid || x.Microseconds < 0 || x.Microseconds > microsPerDay {
			return nil, unsupported("invalid time of day")
		}
		return []any{tagTimeDay, strconv.FormatInt(x.Microseconds, 10)}, nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			enc, err := encodeValue(e, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = enc
		}
		return []any{tagArray, out}, nil
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			if !sqsSafe(k) {
				return nil, unsupported("object key is not valid UTF-8")
			}
			enc, err := encodeValue(e, depth+1)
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

// strictUnmarshal decodes exactly one JSON value, refusing unknown fields
// and trailing data.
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

// parseInt accepts only plain decimal integers.
func parseInt(tag, s string, bits int) (int64, error) {
	digits := strings.TrimPrefix(s, "-")
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, badValue(tag, "not a decimal integer")
	}
	if bits == 0 {
		return 0, nil
	}
	n, err := strconv.ParseInt(s, 10, bits)
	if err != nil {
		return 0, badValue(tag, "out of range")
	}
	return n, nil
}

func decodeValue(raw json.RawMessage, depth int) (any, error) {
	if depth > maxValueDepth {
		return nil, badValue("value", "nesting too deep")
	}
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil || len(parts) == 0 || len(parts) > 2 {
		return nil, badValue("value", "not a tagged value")
	}
	var tag string
	if err := json.Unmarshal(parts[0], &tag); err != nil {
		return nil, badValue("value", "tag is not a string")
	}
	if tag == tagNull {
		if len(parts) != 1 {
			return nil, badValue(tag, "unexpected payload")
		}
		return nil, nil
	}
	if len(parts) != 2 {
		// The tag comes from the message; do not echo it.
		return nil, badValue("value", "missing payload")
	}
	payload := parts[1]
	str := func() (string, error) {
		var s string
		if bytes.Equal(payload, []byte("null")) || json.Unmarshal(payload, &s) != nil {
			return "", badValue(tag, "payload is not a string")
		}
		return s, nil
	}

	switch tag {
	case tagBool:
		var b bool
		if bytes.Equal(payload, []byte("null")) || json.Unmarshal(payload, &b) != nil {
			return nil, badValue(tag, "payload is not a boolean")
		}
		return b, nil
	case tagInt32, tagInt64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		bits := map[string]int{tagInt32: 32, tagInt64: 64}[tag]
		n, err := parseInt(tag, s, bits)
		if tag == tagInt32 {
			return int32(n), err
		}
		return n, err
	case tagFloat64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "+Inf":
			return math.Inf(1), nil
		case "-Inf":
			return math.Inf(-1), nil
		}
		if s == "" || len(s) > 32 || strings.ContainsAny(s, "_xXpPiInN") {
			return nil, badValue(tag, "not a number")
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, badValue(tag, "not a number")
		}
		return f, nil
	case tagString:
		return str()
	case tagStrB64:
		s, err := str()
		if err != nil {
			return nil, err
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, badValue(tag, "invalid base64")
		}
		return string(b), nil
	case tagUUID:
		s, err := str()
		if err != nil {
			return nil, err
		}
		var out [16]byte
		if len(s) != 32 {
			return nil, badValue(tag, "want 32 hex digits")
		}
		if _, err := hex.Decode(out[:], []byte(s)); err != nil {
			return nil, badValue(tag, "not hex")
		}
		return out, nil
	case tagNumeric:
		var p numericPayload
		if strictUnmarshal(payload, &p) != nil {
			return nil, badValue(tag, "malformed payload")
		}
		return decodeNumeric(p)
	case tagTime:
		var p []int64
		if json.Unmarshal(payload, &p) != nil || len(p) != 2 || p[1] < 0 || p[1] > 999_999_999 {
			return nil, badValue(tag, "malformed payload")
		}
		return time.Unix(p[0], p[1]).UTC(), nil
	case tagTimeDay:
		s, err := str()
		if err != nil {
			return nil, err
		}
		us, err := parseInt(tag, s, 64)
		if err != nil {
			return nil, err
		}
		if us < 0 || us > microsPerDay {
			return nil, badValue(tag, "out of range")
		}
		return pgtype.Time{Microseconds: us, Valid: true}, nil
	case tagArray:
		var elems []json.RawMessage
		if json.Unmarshal(payload, &elems) != nil || elems == nil {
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
		var fields map[string]json.RawMessage
		if json.Unmarshal(payload, &fields) != nil || fields == nil {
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

func decodeNumeric(p numericPayload) (pgtype.Numeric, error) {
	switch {
	case p.NaN && p.Int == "" && p.Inf == 0 && p.Exp == 0:
		return pgtype.Numeric{NaN: true, Valid: true}, nil
	case p.Inf != 0 && p.Int == "" && !p.NaN && p.Exp == 0:
		inf := pgtype.InfinityModifier(p.Inf)
		if inf != pgtype.Infinity && inf != pgtype.NegativeInfinity {
			return pgtype.Numeric{}, badValue(tagNumeric, "invalid infinity")
		}
		return pgtype.Numeric{InfinityModifier: inf, Valid: true}, nil
	case p.Int != "" && !p.NaN && p.Inf == 0:
		if len(p.Int) > maxNumericDigits {
			return pgtype.Numeric{}, badValue(tagNumeric, "too many digits")
		}
		if _, err := parseInt(tagNumeric, p.Int, 0); err != nil {
			return pgtype.Numeric{}, err
		}
		n, ok := new(big.Int).SetString(p.Int, 10)
		if !ok {
			return pgtype.Numeric{}, badValue(tagNumeric, "not a decimal integer")
		}
		return pgtype.Numeric{Int: n, Exp: p.Exp, Valid: true}, nil
	default:
		return pgtype.Numeric{}, badValue(tagNumeric, "inconsistent payload")
	}
}
