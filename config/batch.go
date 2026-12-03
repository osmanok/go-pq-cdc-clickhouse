package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// BatchConfig controls per-table buffering, flush triggers, concurrency, and backpressure.
type BatchConfig struct {
	SizeLimit          int           `json:"sizeLimit" yaml:"sizeLimit"`
	SnapshotSizeLimit  int           `json:"snapshotSizeLimit" yaml:"snapshotSizeLimit"`
	ByteSizeLimit      string        `json:"byteSizeLimit" yaml:"byteSizeLimit"`
	TickerDuration     time.Duration `json:"tickerDuration" yaml:"tickerDuration"`
	MaxInFlightBatches int           `json:"maxInFlightBatches" yaml:"maxInFlightBatches"`
	MaxBufferedBytes   string        `json:"maxBufferedBytes" yaml:"maxBufferedBytes"`
}

// SetDefault fills default batch settings.
func (b *BatchConfig) SetDefault() {
	if b.SizeLimit == 0 {
		b.SizeLimit = 50000
	}
	if b.SnapshotSizeLimit == 0 {
		b.SnapshotSizeLimit = 100000
	}
	if b.ByteSizeLimit == "" {
		b.ByteSizeLimit = "32mb"
	}
	if b.TickerDuration == 0 {
		b.TickerDuration = 2 * time.Second
	}
	if b.MaxInFlightBatches == 0 {
		b.MaxInFlightBatches = 4
	}
	if b.MaxBufferedBytes == "" {
		b.MaxBufferedBytes = "256mb"
	}
}

// Validate checks batch settings and byte-size strings.
func (b *BatchConfig) Validate() error {
	var err error
	if b.SizeLimit <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.sizeLimit must be greater than 0"))
	}
	if b.SnapshotSizeLimit <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.snapshotSizeLimit must be greater than 0"))
	}
	if b.TickerDuration <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.tickerDuration must be greater than 0"))
	}
	if b.MaxInFlightBatches <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.maxInFlightBatches must be greater than 0"))
	}
	byteLimit, bErr := ParseByteSize(b.ByteSizeLimit)
	if bErr != nil {
		err = errors.Join(err, fmt.Errorf("clickhouse.batch.byteSizeLimit: %w", bErr))
	} else if byteLimit <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.byteSizeLimit must be greater than 0"))
	}
	maxBuf, mErr := ParseByteSize(b.MaxBufferedBytes)
	if mErr != nil {
		err = errors.Join(err, fmt.Errorf("clickhouse.batch.maxBufferedBytes: %w", mErr))
	} else if maxBuf <= 0 {
		err = errors.Join(err, errors.New("clickhouse.batch.maxBufferedBytes must be greater than 0"))
	}
	if bErr == nil && mErr == nil && maxBuf < byteLimit {
		err = errors.Join(err, errors.New("clickhouse.batch.maxBufferedBytes must be >= clickhouse.batch.byteSizeLimit"))
	}
	return err
}

// ByteSizeLimitBytes returns the parsed byte limit for a single table batch.
func (b *BatchConfig) ByteSizeLimitBytes() int64 {
	v, err := ParseByteSize(b.ByteSizeLimit)
	if err != nil || v <= 0 {
		return 32 * 1024 * 1024
	}
	return v
}

// MaxBufferedBytesValue returns the parsed global backpressure limit in bytes.
func (b *BatchConfig) MaxBufferedBytesValue() int64 {
	v, err := ParseByteSize(b.MaxBufferedBytes)
	if err != nil || v <= 0 {
		return 256 * 1024 * 1024
	}
	return v
}

// ParseByteSize parses human-readable byte size strings such as "32mb", "512kb", "1gb", or "1024".
func ParseByteSize(s string) (int64, error) {
	raw := strings.TrimSpace(strings.ToLower(s))
	if raw == "" {
		return 0, errors.New("byte size cannot be empty")
	}

	splitIdx := 0
	for splitIdx < len(raw) && (raw[splitIdx] >= '0' && raw[splitIdx] <= '9') {
		splitIdx++
	}
	if splitIdx == 0 {
		return 0, fmt.Errorf("invalid byte size %q", s)
	}

	num, err := strconv.ParseInt(raw[:splitIdx], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q: %w", s, err)
	}

	unit := strings.TrimSpace(raw[splitIdx:])
	var multiplier int64
	switch unit {
	case "", "b":
		multiplier = 1
	case "k", "kb", "kib":
		multiplier = 1024
	case "m", "mb", "mib":
		multiplier = 1024 * 1024
	case "g", "gb", "gib":
		multiplier = 1024 * 1024 * 1024
	default:
		return 0, fmt.Errorf("unknown byte size unit %q in %q", unit, s)
	}

	if num > 0 && multiplier > (1<<62)/num {
		return 0, fmt.Errorf("byte size %q overflows int64", s)
	}
	return num * multiplier, nil
}
