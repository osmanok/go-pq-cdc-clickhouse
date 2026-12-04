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

// SQS bounds: the queue's MaximumMessageSize range, the visibility timeout
// and the long-poll wait. The 10-second visibility floor is ours: a drained
// message must be written to ClickHouse within it.
const (
	SpillMinMessageBytes = 1024
	SpillMaxMessageBytes = 1024 * 1024

	spillMinVisibility = 10 * time.Second
	spillMaxVisibility = 12 * time.Hour
	spillMaxWait       = 20
)

// SpillDrainConfig configures the reader that replays spilled batches.
type SpillDrainConfig struct {
	Concurrency     int `json:"concurrency" yaml:"concurrency"`
	WaitTimeSeconds int `json:"waitTimeSeconds" yaml:"waitTimeSeconds"`
}

// SpillConfig configures spilling batches to an SQS queue while ClickHouse
// is unreachable. It has no credential fields: the queue client uses the
// AWS default credential chain.
type SpillConfig struct {
	Enabled  bool   `json:"enabled" yaml:"enabled"`
	QueueURL string `json:"queueURL" yaml:"queueURL"`
	// After is how long retryable write errors must last without a success
	// before the circuit opens and batches go to the queue.
	After time.Duration `json:"after" yaml:"after"`
	// ProbeInterval is how often ClickHouse is pinged while the circuit is open.
	ProbeInterval     time.Duration    `json:"probeInterval" yaml:"probeInterval"`
	MaxMessageBytes   int              `json:"maxMessageBytes" yaml:"maxMessageBytes"`
	VisibilityTimeout time.Duration    `json:"visibilityTimeout" yaml:"visibilityTimeout"`
	Drain             SpillDrainConfig `json:"drain" yaml:"drain"`
}

// SetDefault fills default spill settings.
func (s *SpillConfig) SetDefault() {
	if s.After == 0 {
		s.After = 2 * time.Minute
	}
	if s.ProbeInterval == 0 {
		s.ProbeInterval = 15 * time.Second
	}
	if s.MaxMessageBytes == 0 {
		s.MaxMessageBytes = 256 * 1024
	}
	if s.VisibilityTimeout == 0 {
		s.VisibilityTimeout = 5 * time.Minute
	}
	if s.Drain.Concurrency == 0 {
		s.Drain.Concurrency = 1
	}
	if s.Drain.WaitTimeSeconds == 0 {
		s.Drain.WaitTimeSeconds = spillMaxWait
	}
}

// validateSpill checks the spill settings when spill is enabled.
func (c *ClickHouseConfig) validateSpill() error {
	s := c.Spill
	if !s.Enabled {
		return nil
	}
	var err error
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
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.maxMessageBytes must be between %d and %d, got %d",
			SpillMinMessageBytes, SpillMaxMessageBytes, s.MaxMessageBytes))
	}
	if s.VisibilityTimeout < spillMinVisibility || s.VisibilityTimeout > spillMaxVisibility {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.visibilityTimeout must be between %s and %s", spillMinVisibility, spillMaxVisibility))
	}
	if s.VisibilityTimeout%time.Second != 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.visibilityTimeout must be whole seconds"))
	}
	if s.Drain.Concurrency <= 0 {
		err = errors.Join(err, errors.New("clickhouse.spill.drain.concurrency must be greater than 0"))
	}
	if s.Drain.WaitTimeSeconds < 1 || s.Drain.WaitTimeSeconds > spillMaxWait {
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.drain.waitTimeSeconds must be between 1 and %d", spillMaxWait))
	}
	if need := s.Drain.Concurrency + c.Batch.MaxInFlightBatches; need > c.MaxOpenConns {
		err = errors.Join(err, fmt.Errorf("clickhouse.maxOpenConns (%d) must be at least batch.maxInFlightBatches + spill.drain.concurrency (%d)", c.MaxOpenConns, need))
	}

	// append_only rows carry no version, so an unordered at-least-once replay
	// would duplicate them. Excluding only those tables would not help: their
	// un-acked events would still stall the slot.
	var appendOnly []string
	if len(c.TableMapping) == 0 && c.SyncMode == SyncModeAppendOnly {
		appendOnly = append(appendOnly, "clickhouse.syncMode")
	}
	for key, rule := range c.TableMapping {
		if rule.SyncMode == SyncModeAppendOnly || (rule.SyncMode == "" && c.SyncMode == SyncModeAppendOnly) {
			appendOnly = append(appendOnly, key)
		}
	}
	if len(appendOnly) > 0 {
		sort.Strings(appendOnly)
		err = errors.Join(err, fmt.Errorf("clickhouse.spill.enabled cannot be used with syncMode 'append_only' (%s): replayed rows would be duplicated",
			strings.Join(appendOnly, ", ")))
	}
	return err
}

// validateQueueURL accepts https, and plain http only to a loopback host
// (a local emulator). Credentials in the URL are refused.
func validateQueueURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("cannot be empty when spill is enabled")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.User != nil {
		return errors.New("must not contain credentials")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return fmt.Errorf("must use https, got scheme %q", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return errors.New("must have a host")
	}
	if ip := net.ParseIP(host); u.Scheme == "http" && host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return errors.New("must use https; plain http is allowed only for a loopback host")
	}
	return nil
}

// SpillTargetAllowed reports whether a spilled batch may be written to
// database.table: a mapped target table, or with no tableMapping any table in
// clickhouse.database. Decoded messages are checked with the same rule.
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
