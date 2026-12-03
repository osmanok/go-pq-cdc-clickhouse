package config

import (
	"errors"
	"fmt"
	"time"
)

// PermanentErrorPolicy selects behavior when a non-retryable write or mapping error occurs.
type PermanentErrorPolicy string

const (
	PermanentErrorFailFast PermanentErrorPolicy = "fail_fast"
	PermanentErrorDLQ      PermanentErrorPolicy = "dlq"
)

// RetryConfig configures backoff and permanent error handling for ClickHouse writes.
type RetryConfig struct {
	MaxAttempts      int                  `json:"maxAttempts" yaml:"maxAttempts"`
	InitialInterval  time.Duration        `json:"initialInterval" yaml:"initialInterval"`
	MaxInterval      time.Duration        `json:"maxInterval" yaml:"maxInterval"`
	Multiplier       float64              `json:"multiplier" yaml:"multiplier"`
	OnPermanentError PermanentErrorPolicy `json:"onPermanentError" yaml:"onPermanentError"`
}

// SetDefault fills default retry settings.
func (r *RetryConfig) SetDefault() {
	if r.InitialInterval == 0 {
		r.InitialInterval = 500 * time.Millisecond
	}
	if r.MaxInterval == 0 {
		r.MaxInterval = 30 * time.Second
	}
	if r.Multiplier == 0 {
		r.Multiplier = 2.0
	}
	if r.OnPermanentError == "" {
		r.OnPermanentError = PermanentErrorFailFast
	}
}

// Validate validates retry configuration values.
func (r *RetryConfig) Validate() error {
	var err error
	if r.MaxAttempts < 0 {
		err = errors.Join(err, errors.New("clickhouse.retry.maxAttempts must be >= 0"))
	}
	if r.InitialInterval <= 0 {
		err = errors.Join(err, errors.New("clickhouse.retry.initialInterval must be greater than 0"))
	}
	if r.MaxInterval <= 0 {
		err = errors.Join(err, errors.New("clickhouse.retry.maxInterval must be greater than 0"))
	}
	if r.MaxInterval < r.InitialInterval {
		err = errors.Join(err, errors.New("clickhouse.retry.maxInterval must be >= initialInterval"))
	}
	if r.Multiplier < 1.0 {
		err = errors.Join(err, errors.New("clickhouse.retry.multiplier must be >= 1.0"))
	}
	switch r.OnPermanentError {
	case PermanentErrorFailFast, PermanentErrorDLQ:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.retry.onPermanentError must be 'fail_fast' or 'dlq', got %q", r.OnPermanentError))
	}
	return err
}
