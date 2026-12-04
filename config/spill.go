package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"time"
)

// SpillType selects the external queue that holds batches while ClickHouse is unreachable.
type SpillType string

const (
	// SpillTypeSQS spills to a standard (non-FIFO) Amazon SQS queue.
	SpillTypeSQS SpillType = "sqs"
)

// SpillCompression selects how spilled message bodies are compressed.
type SpillCompression string

const (
	// SpillCompressionZSTD compresses bodies with zstd and base64-encodes them.
	SpillCompressionZSTD SpillCompression = "zstd"
	// SpillCompressionNone sends bodies as plain JSON.
	SpillCompressionNone SpillCompression = "none"
)

// SQS message size bounds, the range of the queue's MaximumMessageSize attribute.
const (
	SpillMinMessageBytes = 1024
	SpillMaxMessageBytes = 1024 * 1024
)

// SQS bounds for the visibility timeout and the long-poll wait time. The
// 10-second floor is ours: a drained batch must fit in the visibility timeout.
const (
	spillMinVisibilityTimeout = 10 * time.Second
	spillMaxVisibilityTimeout = 12 * time.Hour
	spillMaxWaitTimeSeconds   = 20
)

// SpillDrainConfig configures the background reader that replays spilled
// batches into ClickHouse.
type SpillDrainConfig struct {
	// Concurrency is the number of drain workers. Drain writes have their own
	// in-flight limit and do not take the live stream's slots.
	Concurrency int `json:"concurrency" yaml:"concurrency"`
	// WaitTimeSeconds is the long-poll wait for each receive, 1 to 20.
	WaitTimeSeconds int `json:"waitTimeSeconds" yaml:"waitTimeSeconds"`
}

// SpillConfig configures spilling batches to an external queue while ClickHouse
// is unreachable, so the PostgreSQL slot can keep acknowledging WAL.
//
// It has no credential fields: the queue client takes credentials from the
// platform's default credential chain.
type SpillConfig struct {
	Enabled  bool      `json:"enabled" yaml:"enabled"`
	Type     SpillType `json:"type" yaml:"type"`
	QueueURL string    `json:"queueURL" yaml:"queueURL"`
	// After is how long retryable ClickHouse errors must last without a
	// success before the circuit opens and batches go to the queue.
	After time.Duration `json:"after" yaml:"after"`
	// ProbeInterval is how often ClickHouse is probed while the circuit is open.
	ProbeInterval time.Duration `json:"probeInterval" yaml:"probeInterval"`
	// MaxMessageBytes caps every message body, after compression and encoding.
	MaxMessageBytes int              `json:"maxMessageBytes" yaml:"maxMessageBytes"`
	Compression     SpillCompression `json:"compression" yaml:"compression"`
	// VisibilityTimeout hides a received message from other receivers while it
	// is written to ClickHouse. A message not deleted in time is received again.
	VisibilityTimeout time.Duration `json:"visibilityTimeout" yaml:"visibilityTimeout"`
	// QuietPeriod is how long the queue must report zero messages before a
	// held TRUNCATE runs. Queue counts are approximate, so this must not be short.
	QuietPeriod time.Duration    `json:"quietPeriod" yaml:"quietPeriod"`
	Drain       SpillDrainConfig `json:"drain" yaml:"drain"`
}

// SetDefault fills default spill settings.
func (s *SpillConfig) SetDefault() {
	if s.Type == "" {
		s.Type = SpillTypeSQS
	}
	if s.After == 0 {
		s.After = 2 * time.Minute
	}
	if s.ProbeInterval == 0 {
		s.ProbeInterval = 10 * time.Second
	}
	if s.MaxMessageBytes == 0 {
		s.MaxMessageBytes = 256 * 1024
	}
	if s.Compression == "" {
		s.Compression = SpillCompressionZSTD
	}
	if s.VisibilityTimeout == 0 {
		s.VisibilityTimeout = 5 * time.Minute
	}
	if s.QuietPeriod == 0 {
		s.QuietPeriod = 60 * time.Second
	}
	if s.Drain.Concurrency == 0 {
		s.Drain.Concurrency = 2
	}
	if s.Drain.WaitTimeSeconds == 0 {
		s.Drain.WaitTimeSeconds = spillMaxWaitTimeSeconds
	}
}

// Validate checks the spill settings on their own. Rules that depend on the
// rest of the ClickHouse configuration are in ClickHouseConfig.validateSpill.
// A disabled spill is not validated.
func (s *SpillConfig) Validate() error {
	if !s.Enabled {
		return nil
	}
	var err error
	if s.Type != SpillTypeSQS {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.type must be 'sqs', got %q", s.Type))
	}
	if uErr := validateQueueURL(s.QueueURL); uErr != nil {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.queueURL: %w", uErr))
	}
	if s.After <= 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.after must be greater than 0"))
	}
	if s.ProbeInterval <= 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.probeInterval must be greater than 0"))
	}
	if s.MaxMessageBytes < SpillMinMessageBytes || s.MaxMessageBytes > SpillMaxMessageBytes {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.maxMessageBytes must be between %d and %d (the SQS message size range), got %d",
			SpillMinMessageBytes, SpillMaxMessageBytes, s.MaxMessageBytes))
	}
	switch s.Compression {
	case SpillCompressionZSTD, SpillCompressionNone:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.compression must be 'zstd' or 'none', got %q", s.Compression))
	}
	if s.VisibilityTimeout < spillMinVisibilityTimeout || s.VisibilityTimeout > spillMaxVisibilityTimeout {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.visibilityTimeout must be between %s and %s, got %s",
			spillMinVisibilityTimeout, spillMaxVisibilityTimeout, s.VisibilityTimeout))
	}
	if s.VisibilityTimeout%time.Second != 0 {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.visibilityTimeout must be whole seconds, got %s", s.VisibilityTimeout))
	}
	if s.QuietPeriod <= 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.quietPeriod must be greater than 0"))
	}
	if s.Drain.Concurrency <= 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.drain.concurrency must be greater than 0"))
	}
	if s.Drain.WaitTimeSeconds < 1 || s.Drain.WaitTimeSeconds > spillMaxWaitTimeSeconds {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.drain.waitTimeSeconds must be between 1 and %d, got %d",
			spillMaxWaitTimeSeconds, s.Drain.WaitTimeSeconds))
	}
	return err
}

// validateQueueURL accepts https URLs, and plain http only to a loopback host
// (a local emulator such as LocalStack). Credentials in the URL are refused.
func validateQueueURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("cannot be empty when spill is enabled")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.User != nil {
		return errors.New("must not contain credentials; they come from the default credential chain")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return fmt.Errorf("must use https, got scheme %q", u.Scheme)
	}
	if u.Hostname() == "" {
		return errors.New("must have a host")
	}
	if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
		return errors.New("must use https; plain http is allowed only for a loopback host")
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validateSpill checks the spill rules that depend on the rest of the ClickHouse configuration.
func (c *ClickHouseConfig) validateSpill() error {
	if !c.Spill.Enabled {
		return nil
	}
	err := c.Spill.Validate()

	// Rows of append_only tables carry no version, so an at-least-once,
	// unordered replay would duplicate changelog rows. Excluding only those
	// tables would not help: their un-acked events still stall the slot.
	if len(c.TableMapping) == 0 {
		if c.SyncMode == SyncModeAppendOnly {
			err = errors.Join(err, errors.New("clickhouse.spill.enabled cannot be used with syncMode 'append_only': replayed changelog rows would be duplicated"))
		}
	} else {
		var appendOnly []string
		for key, rule := range c.TableMapping {
			mode := rule.SyncMode
			if mode == "" {
				mode = c.SyncMode
			}
			if mode == SyncModeAppendOnly {
				appendOnly = append(appendOnly, key)
			}
		}
		if len(appendOnly) > 0 {
			sort.Strings(appendOnly)
			err = errors.Join(err, fmt.Errorf("clickhouse.spill.enabled cannot be used with syncMode 'append_only' tables (%s): replayed changelog rows would be duplicated",
				strings.Join(appendOnly, ", ")))
		}
	}

	if need := c.Spill.Drain.Concurrency + c.Batch.MaxInFlightBatches; need > c.MaxOpenConns {
		err = errors.Join(err, fmt.Errorf("clickhouse.maxOpenConns (%d) must be at least clickhouse.batch.maxInFlightBatches + clickhouse.spill.drain.concurrency (%d)",
			c.MaxOpenConns, need))
	}
	return err
}

// SpillTargetAllowed reports whether a spilled batch may be written to
// database.table. With a tableMapping, only the mapped target tables are
// allowed; without one, any table in clickhouse.database is. A spilled
// message comes from outside the process, so its target is checked again on
// decode with this same rule.
func (c *ClickHouseConfig) SpillTargetAllowed(database, table string) bool {
	if database == "" || table == "" {
		return false
	}
	if len(c.TableMapping) == 0 {
		return database == c.Database
	}
	for _, rule := range c.TableMapping {
		db := rule.Database
		if db == "" {
			db = c.Database
		}
		if db == database && rule.Table == table {
			return true
		}
	}
	return false
}
