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

// A value is a JSON array [tag] or [tag, payload]; the tag names the exact Go
// type go-pq-cdc decoded, so a replayed value converts to the same ClickHouse
// value. Only the types of the supported PostgreSQL columns are carried:
// uuid, text/varchar, integer, bigint, boolean, numeric, double precision,
// timestamp, date, time, json/jsonb and arrays of them.
const (
	tagNull    = "z"   // nil
	tagBool    = "b"   // bool
	tagInt32   = "i32" // int32, decimal string
	tagInt64   = "i64" // int64, decimal string
	tagFloat64 = "f64" // float64, shortest exact string; NaN and ±Inf allowed
	tagString  = "s"   // string that is valid UTF-8 and allowed in an SQS body
	tagStrB64  = "sb"  // any other string, base64
	tagUUID    = "a16" // [16]byte, 32 hex digits
	tagNumeric = "num" // pgtype.Numeric
	tagTime    = "t"   // time.Time in UTC: [unix seconds, nanoseconds]
	tagTimeDay = "pgt" // pgtype.Time, microseconds since midnight
	tagArray   = "arr" // []any
	tagObject  = "obj" // map[string]any
)

const (
	maxValueDepth    = 32
	maxNumericDigits = 200_000 // above PostgreSQL's numeric limit
	microsPerDay     = 86_400_000_000
)

// ErrUnsupportedValue is returned for a value the codec does not carry; its
// batch is not spilled.
var ErrUnsupportedValue = errors.New("value type is not supported by the spill codec")

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsupportedValue, fmt.Sprintf(format, args...))
}

// badValue never includes the value: decoded messages hold customer data.
func badValue(tag, reason string) error { return fmt.Errorf("invalid value: %s: %s", tag, reason) }

// sqsSafe reports whether s is valid UTF-8 without U+FFFE and U+FFFF, which
// SQS rejects. JSON escapes control characters.
func sqsSafe(s string) bool { return utf8.ValidString(s) && !strings.ContainsAny(s, "￾￿") }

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
		case !x.Valid || (x.Int == nil && !x.NaN && x.InfinityModifier == pgtype.Finite):
			return nil, unsupported("invalid numeric")
		case x.NaN:
			return []any{tagNumeric, numericPayload{NaN: true}}, nil
		case x.InfinityModifier != pgtype.Finite:
			return []any{tagNumeric, numericPayload{Inf: int8(x.InfinityModifier)}}, nil
		}
		return []any{tagNumeric, numericPayload{Int: x.Int.String(), Exp: x.Exp}}, nil
	case time.Time:
		// timestamp and date columns decode in UTC; other zones are not carried.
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

// payload decodes a non-null payload of type T.
func payload[T any](tag string, p json.RawMessage) (T, error) {
	var v T
	if bytes.Equal(p, []byte("null")) || strictUnmarshal(p, &v) != nil {
		return v, badValue(tag, "malformed payload")
	}
	return v, nil
}

// parseInt accepts only plain decimal integers; bits 0 only validates.
func parseInt(tag, s string, bits int) (int64, error) {
	if d := strings.TrimPrefix(s, "-"); d == "" || strings.Trim(d, "0123456789") != "" {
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
	var parts []json.RawMessage
	if depth > maxValueDepth || json.Unmarshal(raw, &parts) != nil || len(parts) == 0 || len(parts) > 2 {
		return nil, badValue("value", "not a tagged value")
	}
	tag, err := payload[string]("value", parts[0])
	if err != nil || tag == tagNull {
		if err == nil && len(parts) != 1 {
			err = badValue(tag, "unexpected payload")
		}
		return nil, err
	}
	if len(parts) != 2 {
		return nil, badValue("value", "missing payload") // the tag is not echoed
	}
	p := parts[1]
	switch tag {
	case tagBool:
		return payload[bool](tag, p)
	case tagInt32, tagInt64, tagTimeDay:
		s, err := payload[string](tag, p)
		if err != nil {
			return nil, err
		}
		n, err := parseInt(tag, s, map[string]int{tagInt32: 32, tagInt64: 64, tagTimeDay: 64}[tag])
		switch {
		case err != nil:
			return nil, err
		case tag == tagInt32:
			return int32(n), nil
		case tag == tagInt64:
			return n, nil
		case n < 0 || n > microsPerDay:
			return nil, badValue(tag, "out of range")
		}
		return pgtype.Time{Microseconds: n, Valid: true}, nil
	case tagFloat64:
		s, err := payload[string](tag, p)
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
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || len(s) > 32 || strings.ContainsAny(s, "_xXpPiInN") {
			return nil, badValue(tag, "not a number")
		}
		return f, nil
	case tagString:
		return payload[string](tag, p)
	case tagStrB64:
		b, err := payload[[]byte](tag, p) // base64 in JSON
		return string(b), err
	case tagUUID:
		s, err := payload[string](tag, p)
		var out [16]byte
		if err != nil || len(s) != 32 {
			return nil, badValue(tag, "want 32 hex digits")
		}
		if _, err := hex.Decode(out[:], []byte(s)); err != nil {
			return nil, badValue(tag, "not hex")
		}
		return out, nil
	case tagNumeric:
		np, err := payload[numericPayload](tag, p)
		if err != nil {
			return nil, err
		}
		return decodeNumeric(np)
	case tagTime:
		ts, err := payload[[]int64](tag, p)
		if err != nil || len(ts) != 2 || ts[1] < 0 || ts[1] > 999_999_999 {
			return nil, badValue(tag, "malformed payload")
		}
		return time.Unix(ts[0], ts[1]).UTC(), nil
	case tagArray:
		elems, err := payload[[]json.RawMessage](tag, p)
		if err != nil {
			return nil, err
		}
		out := make([]any, len(elems))
		for i, e := range elems {
			if out[i], err = decodeValue(e, depth+1); err != nil {
				return nil, err
			}
		}
		return out, nil
	case tagObject:
		fields, err := payload[map[string]json.RawMessage](tag, p)
		if err != nil {
			return nil, err
		}
		out := make(map[string]any, len(fields))
		for k, e := range fields {
			if out[k], err = decodeValue(e, depth+1); err != nil {
				return nil, err
			}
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
	case p.Int != "" && !p.NaN && p.Inf == 0 && len(p.Int) <= maxNumericDigits:
		if _, err := parseInt(tagNumeric, p.Int, 0); err != nil {
			return pgtype.Numeric{}, err
		}
		n, _ := new(big.Int).SetString(p.Int, 10)
		return pgtype.Numeric{Int: n, Exp: p.Exp, Valid: true}, nil
	default:
		return pgtype.Numeric{}, badValue(tagNumeric, "inconsistent payload")
	}
}
