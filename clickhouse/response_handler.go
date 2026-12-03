package clickhouse

import (
	"context"

	"github.com/Trendyol/go-pq-cdc/logger"
)

// ResponseHandler observes batch write completions and errors.
type ResponseHandler interface {
	OnSuccess(ctx context.Context, result *BatchResult)
	OnError(ctx context.Context, result *BatchResult, err error)
}

// DefaultResponseHandler logs batch write errors and debug-level completions.
type DefaultResponseHandler struct {
	logger logger.Logger
}

// NewDefaultResponseHandler returns a ResponseHandler backed by the given logger.
func NewDefaultResponseHandler(l logger.Logger) ResponseHandler {
	return &DefaultResponseHandler{logger: l}
}

func (h *DefaultResponseHandler) OnSuccess(_ context.Context, result *BatchResult) {
	if h.logger == nil || result == nil {
		return
	}
	h.logger.Debug("clickhouse batch flushed",
		"database", result.Database,
		"table", result.Table,
		"rows", result.RowCount,
		"bytes", result.ByteSize,
		"duration", result.Duration.String(),
		"attempts", result.Attempts,
	)
}

func (h *DefaultResponseHandler) OnError(_ context.Context, result *BatchResult, err error) {
	if h.logger == nil {
		return
	}
	if result == nil {
		h.logger.Error("clickhouse batch write failed", "error", err)
		return
	}
	h.logger.Error("clickhouse batch write failed",
		"database", result.Database,
		"table", result.Table,
		"rows", result.RowCount,
		"firstLSN", result.FirstLSN.String(),
		"lastLSN", result.LastLSN.String(),
		"attempts", result.Attempts,
		"error", err,
	)
}
