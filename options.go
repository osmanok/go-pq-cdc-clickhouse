package clickhousecdc

import (
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/batch"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
)

type options struct {
	responseHandler clickhouse.ResponseHandler
	logger          logger.Logger
	client          clickhouse.Client
	errorHandler    batch.ErrorHandler
	metrics         *metric.Metrics
	spillQueue      spill.Queue
}

// WithSpillQueue sets the queue that holds batches while ClickHouse is
// unreachable. It is required when clickhouse.spill.enabled is true, and
// refused when it is false. Spill is library-only: the CLI cannot set it.
// For SQS, build the queue with the separate github.com/osmanok/go-pq-cdc-clickhouse/spill/sqs module.
func WithSpillQueue(q spill.Queue) Option {
	return func(o *options) {
		o.spillQueue = q
	}
}

// Option configures optional dependencies and hooks on a Connector.
type Option func(*options)

// WithMetrics provides an explicit metric.Metrics instance (otherwise a fresh one is created).
func WithMetrics(m *metric.Metrics) Option {
	return func(o *options) {
		o.metrics = m
	}
}

// WithResponseHandler registers a hook called on every batch write completion or error.
func WithResponseHandler(h clickhouse.ResponseHandler) Option {
	return func(o *options) {
		o.responseHandler = h
	}
}

// WithLogger sets a custom logger for ClickHouse connector components.
func WithLogger(l logger.Logger) Option {
	return func(o *options) {
		o.logger = l
	}
}

// WithClickHouseClient injects a pre-built or mocked clickhouse.Client.
func WithClickHouseClient(c clickhouse.Client) Option {
	return func(o *options) {
		o.client = c
	}
}

// WithErrorHandler registers a custom callback invoked on permanent batch write errors.
// Returning nil marks the failed batch sequences as acknowledged and continues streaming;
// returning a non-nil error halts the connector.
func WithErrorHandler(fn batch.ErrorHandler) Option {
	return func(o *options) {
		o.errorHandler = fn
	}
}
