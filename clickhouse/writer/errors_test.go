package writer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
)

func TestErrorClassification(t *testing.T) {
	ctx := context.Background()

	assert.True(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeTooManyParts}))
	assert.True(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeMemoryLimitExceeded}))
	assert.True(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeKeeperException}))
	assert.True(t, IsRetryable(ctx, io.EOF))
	assert.True(t, IsRetryable(ctx, &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}))

	assert.False(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeTypeMismatch}))
	assert.False(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeAccessDenied}))
	assert.False(t, IsRetryable(ctx, &ch.Exception{Code: ErrCodeDecimalOverflow}))

	assert.True(t, IsSchemaError(&ch.Exception{Code: ErrCodeNoSuchColumnInTable}))
	assert.True(t, IsSchemaError(&ch.Exception{Code: ErrCodeUnknownTable}))
	assert.False(t, IsSchemaError(&ch.Exception{Code: ErrCodeTooManyParts}))

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	assert.False(t, IsRetryable(cancelledCtx, io.EOF))
}

// Over HTTP, clickhouse-go returns server errors as plain text in the shape
// "clickhouse [execute]:: <status> code: <body>" (conn_http.go), not as
// *ch.Exception. They must classify the same as their native counterparts.
func TestErrorClassification_HTTPDriverErrors(t *testing.T) {
	ctx := context.Background()
	httpErr := func(status int, body string) error {
		// Wrapped the way NativeWriter.writeOnce wraps a failed Send.
		return fmt.Errorf("send batch to analytics.users: %w",
			fmt.Errorf("clickhouse [execute]:: %d code: %s", status, body))
	}

	tooManyParts := httpErr(500, "Code: 252. DB::Exception: Too many parts (300). (TOO_MANY_PARTS) (version 24.8.4.13 (official build))")
	assert.True(t, IsRetryable(ctx, tooManyParts))
	assert.Equal(t, "252", ErrorCodeString(tooManyParts))

	assert.True(t, IsRetryable(ctx, httpErr(503, "Service Unavailable")))
	assert.Equal(t, "http_503", ErrorCodeString(httpErr(503, "Service Unavailable")))

	noColumn := httpErr(404, "Code: 16. DB::Exception: No such column bio in table analytics.users. (NO_SUCH_COLUMN_IN_TABLE)")
	assert.True(t, IsSchemaError(noColumn))
	assert.False(t, IsRetryable(ctx, noColumn))

	typeMismatch := httpErr(500, "Code: 53. DB::Exception: Type mismatch. (TYPE_MISMATCH)")
	assert.False(t, IsRetryable(ctx, typeMismatch))
	assert.False(t, IsSchemaError(typeMismatch))

	// Over HTTP the driver checks INSERT columns itself (DESCRIBE TABLE) and
	// reports a column the table lacks without asking the server.
	staleColumn := fmt.Errorf("prepare batch for analytics.users: %w",
		errors.New("column bio is not present in the table analytics.users"))
	assert.True(t, IsSchemaError(staleColumn))
	assert.False(t, IsRetryable(ctx, staleColumn))

	// Text that merely mentions a code outside the driver's HTTP shape is not parsed.
	assert.False(t, IsSchemaError(errors.New("mapping failed: Code: 16. something")))
}
