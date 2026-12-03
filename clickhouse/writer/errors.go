package writer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	ch "github.com/ClickHouse/clickhouse-go/v2"
)

// ClickHouse server error codes (src/Common/ErrorCodes.cpp).
const (
	ErrCodeNoSuchColumnInTable      int32 = 16
	ErrCodeUnknownTable             int32 = 60
	ErrCodeTypeMismatch             int32 = 53
	ErrCodeCannotParseInputAssert   int32 = 6
	ErrCodeCannotParseInput         int32 = 27
	ErrCodeTimeoutExceeded          int32 = 159
	ErrCodeTooManySimultaneousQuery int32 = 202
	ErrCodeMemoryLimitExceeded      int32 = 241
	ErrCodeTableIsReadOnly          int32 = 242
	ErrCodeTooManyParts             int32 = 252
	ErrCodeDecimalOverflow          int32 = 407
	ErrCodeAccessDenied             int32 = 497
	ErrCodeAuthenticationFailed     int32 = 516
	ErrCodeKeeperException          int32 = 999
	ErrCodeAllConnectionTriesFailed int32 = 279
	ErrCodeNetworkError             int32 = 210
	ErrCodeSocketTimeout            int32 = 209
)

// HTTPStatusError represents an error response returned by ClickHouse's HTTP interface.
// The writer recovers it from clickhouse-go's text errors; see asHTTPError.
type HTTPStatusError struct {
	StatusCode    int
	ExceptionCode int32
	Body          string
}

func (e *HTTPStatusError) Error() string {
	if e.ExceptionCode != 0 {
		return fmt.Sprintf("clickhouse http %d (code %d): %s", e.StatusCode, e.ExceptionCode, strings.TrimSpace(e.Body))
	}
	return fmt.Sprintf("clickhouse http %d: %s", e.StatusCode, strings.TrimSpace(e.Body))
}

// clickhouse-go (conn_http.go, executeRequest) reports a non-200 HTTP response
// as fmt.Errorf("clickhouse [execute]:: %d code: %s", status, body), and the
// body of a server exception starts with "Code: N.".
var (
	httpDriverErrRe = regexp.MustCompile(`clickhouse \[execute\]:: (\d{3}) code: (.*)`)
	exceptionCodeRe = regexp.MustCompile(`^Code: (\d+)\.`)
	// Over HTTP the driver validates INSERT columns against DESCRIBE TABLE
	// and reports a missing one itself (conn_http_batch.go, prepareBatch).
	httpMissingColumnRe = regexp.MustCompile(`column \S+ is not present in the table \S+`)
)

// asHTTPError returns err as an *HTTPStatusError, parsing clickhouse-go's text
// form when err is not one already.
func asHTTPError(err error) (*HTTPStatusError, bool) {
	var httpErr *HTTPStatusError
	if errors.As(err, &httpErr) {
		return httpErr, true
	}
	m := httpDriverErrRe.FindStringSubmatch(err.Error())
	if m == nil {
		return nil, false
	}
	status, _ := strconv.Atoi(m[1])
	parsed := &HTTPStatusError{StatusCode: status, Body: m[2]}
	if c := exceptionCodeRe.FindStringSubmatch(m[2]); c != nil {
		if code, convErr := strconv.ParseInt(c[1], 10, 32); convErr == nil {
			parsed.ExceptionCode = int32(code)
		}
	}
	return parsed, true
}

func isRetryableCode(code int32) (known bool, retryable bool) {
	switch code {
	case ErrCodeTimeoutExceeded,
		ErrCodeTooManySimultaneousQuery,
		ErrCodeSocketTimeout,
		ErrCodeNetworkError,
		ErrCodeMemoryLimitExceeded,
		ErrCodeTableIsReadOnly,
		ErrCodeTooManyParts,
		ErrCodeAllConnectionTriesFailed,
		ErrCodeKeeperException:
		return true, true
	case ErrCodeTypeMismatch,
		ErrCodeCannotParseInputAssert,
		ErrCodeCannotParseInput,
		ErrCodeDecimalOverflow,
		ErrCodeAccessDenied,
		ErrCodeAuthenticationFailed,
		ErrCodeNoSuchColumnInTable,
		ErrCodeUnknownTable:
		return true, false
	default:
		return false, false
	}
}

// IsSchemaError reports whether err indicates stale local ClickHouse column/table metadata.
func IsSchemaError(err error) bool {
	if err == nil {
		return false
	}
	var chEx *ch.Exception
	if errors.As(err, &chEx) {
		return chEx.Code == ErrCodeNoSuchColumnInTable || chEx.Code == ErrCodeUnknownTable
	}
	if httpErr, ok := asHTTPError(err); ok {
		return httpErr.ExceptionCode == ErrCodeNoSuchColumnInTable || httpErr.ExceptionCode == ErrCodeUnknownTable
	}
	return httpMissingColumnRe.MatchString(err.Error())
}

// IsRetryable reports whether err is a transient ClickHouse/network error that should be retried.
// If parentCtx is already cancelled, errors are not retried.
func IsRetryable(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}

	var chEx *ch.Exception
	if errors.As(err, &chEx) {
		if known, retry := isRetryableCode(chEx.Code); known {
			return retry
		}
	}

	if httpErr, ok := asHTTPError(err); ok {
		if httpErr.ExceptionCode != 0 {
			if known, retry := isRetryableCode(httpErr.ExceptionCode); known {
				return retry
			}
		}
		switch httpErr.StatusCode {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}

	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "i/o timeout")
}

// ErrorCodeString returns a low-cardinality error code label for Prometheus retry metrics.
func ErrorCodeString(err error) string {
	if err == nil {
		return "none"
	}
	var chEx *ch.Exception
	if errors.As(err, &chEx) {
		return strconv.FormatInt(int64(chEx.Code), 10)
	}
	if httpErr, ok := asHTTPError(err); ok {
		if httpErr.ExceptionCode != 0 {
			return strconv.FormatInt(int64(httpErr.ExceptionCode), 10)
		}
		return "http_" + strconv.Itoa(httpErr.StatusCode)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "network"
}
