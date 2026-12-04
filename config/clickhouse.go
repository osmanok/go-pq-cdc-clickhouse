package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Protocol selects the ClickHouse transport protocol.
type Protocol string

const (
	ProtocolNative Protocol = "native"
	ProtocolHTTP   Protocol = "http"
)

// CompressionType selects wire compression for ClickHouse batches.
type CompressionType string

const (
	CompressionLZ4  CompressionType = "lz4"
	CompressionZSTD CompressionType = "zstd"
	CompressionGZIP CompressionType = "gzip"
	CompressionNone CompressionType = "none"
)

// SyncMode determines how CDC events map to ClickHouse tables.
type SyncMode string

const (
	SyncModeReplacing  SyncMode = "replacing"
	SyncModeAppendOnly SyncMode = "append_only"
)

// ToastPolicy controls how unchanged PostgreSQL TOAST columns on UPDATE are handled.
type ToastPolicy string

const (
	ToastPolicyError       ToastPolicy = "error"
	ToastPolicyWarnAndSkip ToastPolicy = "warn_and_skip"
	ToastPolicyAllow       ToastPolicy = "allow"
)

// TruncatePolicy controls how PostgreSQL TRUNCATE events are handled.
type TruncatePolicy string

const (
	TruncatePolicyIgnore        TruncatePolicy = "ignore"
	TruncatePolicyTruncateTable TruncatePolicy = "truncate_table"
	TruncatePolicyCustom        TruncatePolicy = "custom"
)

// NullPolicy controls behavior when nil values target non-nullable ClickHouse columns on inserts/updates.
type NullPolicy string

const (
	NullPolicyDefault NullPolicy = "default"
	NullPolicyError   NullPolicy = "error"
)

// SchemaEvolutionMode controls schema drift behavior on *format.Relation updates.
type SchemaEvolutionMode string

const (
	SchemaEvolutionIgnore    SchemaEvolutionMode = "ignore"
	SchemaEvolutionStrict    SchemaEvolutionMode = "strict"
	SchemaEvolutionAddColumn SchemaEvolutionMode = "add_column"
)

// TLSConfig configures TLS for ClickHouse connections.
type TLSConfig struct {
	Enabled            bool   `json:"enabled" yaml:"enabled"`
	InsecureSkipVerify bool   `json:"insecureSkipVerify" yaml:"insecureSkipVerify"`
	CAFile             string `json:"caFile" yaml:"caFile"`
	CertFile           string `json:"certFile" yaml:"certFile"`
	KeyFile            string `json:"keyFile" yaml:"keyFile"`
}

// MetadataColumnsConfig defines target ClickHouse column names for CDC metadata.
type MetadataColumnsConfig struct {
	Version    string `json:"version" yaml:"version"`
	IsDeleted  string `json:"isDeleted" yaml:"isDeleted"`
	Operation  string `json:"operation" yaml:"operation"`
	LSN        string `json:"lsn" yaml:"lsn"`
	CommitLSN  string `json:"commitLsn" yaml:"commitLsn"`
	XID        string `json:"xid" yaml:"xid"`
	EventTime  string `json:"eventTime" yaml:"eventTime"`
	IngestedAt string `json:"ingestedAt" yaml:"ingestedAt"`
}

// SchemaEvolutionConfig configures handling of PostgreSQL schema changes.
type SchemaEvolutionConfig struct {
	Mode SchemaEvolutionMode `json:"mode" yaml:"mode"`
}

// DefaultDLQRetentionDays is how long DLQ rows are kept when retentionDays is unset.
const DefaultDLQRetentionDays = 30

// DLQConfig configures an optional ClickHouse Dead Letter Queue table.
type DLQConfig struct {
	Enabled  bool   `json:"enabled" yaml:"enabled"`
	Database string `json:"database" yaml:"database"`
	Table    string `json:"table" yaml:"table"`
	// RetentionDays sets a TTL on DLQ rows, which hold raw row payloads.
	// 0 means DefaultDLQRetentionDays; -1 keeps rows forever. It applies only
	// when the connector creates the table.
	RetentionDays int `json:"retentionDays" yaml:"retentionDays"`
}

// ClickHouseConfig holds all ClickHouse connection, batching, mapping, and retry settings.
type ClickHouseConfig struct {
	Addresses       []string                   `json:"addresses" yaml:"addresses"`
	Protocol        Protocol                   `json:"protocol" yaml:"protocol"`
	Database        string                     `json:"database" yaml:"database"`
	Username        string                     `json:"username" yaml:"username"`
	Password        string                     `json:"password" yaml:"password"`
	Cluster         string                     `json:"cluster" yaml:"cluster"`
	TLS             TLSConfig                  `json:"tls" yaml:"tls"`
	Compression     CompressionType            `json:"compression" yaml:"compression"`
	DialTimeout     time.Duration              `json:"dialTimeout" yaml:"dialTimeout"`
	ReadTimeout     time.Duration              `json:"readTimeout" yaml:"readTimeout"`
	MaxOpenConns    int                        `json:"maxOpenConns" yaml:"maxOpenConns"`
	MaxIdleConns    int                        `json:"maxIdleConns" yaml:"maxIdleConns"`
	ConnMaxLifetime time.Duration              `json:"connMaxLifetime" yaml:"connMaxLifetime"`
	Settings        map[string]any             `json:"settings" yaml:"settings"`
	DedupToken      *bool                      `json:"dedupToken" yaml:"dedupToken"`
	SyncMode        SyncMode                   `json:"syncMode" yaml:"syncMode"`
	MetadataColumns MetadataColumnsConfig      `json:"metadataColumns" yaml:"metadataColumns"`
	ToastPolicy     ToastPolicy                `json:"toastPolicy" yaml:"toastPolicy"`
	TruncatePolicy  TruncatePolicy             `json:"truncatePolicy" yaml:"truncatePolicy"`
	NullPolicy      NullPolicy                 `json:"nullPolicy" yaml:"nullPolicy"`
	SchemaEvolution SchemaEvolutionConfig      `json:"schemaEvolution" yaml:"schemaEvolution"`
	Batch           BatchConfig                `json:"batch" yaml:"batch"`
	Retry           RetryConfig                `json:"retry" yaml:"retry"`
	DLQ             DLQConfig                  `json:"dlq" yaml:"dlq"`
	Spill           SpillConfig                `json:"spill" yaml:"spill"`
	TableMapping    map[string]TableRuleConfig `json:"tableMapping" yaml:"tableMapping"`
}

// DedupTokenEnabled reports whether deterministic insert_deduplication_token is enabled.
func (c *ClickHouseConfig) DedupTokenEnabled() bool {
	if c.DedupToken == nil {
		return true
	}
	return *c.DedupToken
}

// SetDefault fills default ClickHouse configuration values.
func (c *ClickHouseConfig) SetDefault() {
	if c.Protocol == "" {
		c.Protocol = ProtocolNative
	}
	if c.Compression == "" {
		c.Compression = CompressionLZ4
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 10 * time.Second
	}
	if c.ReadTimeout == 0 {
		c.ReadTimeout = 60 * time.Second
	}
	if c.MaxOpenConns == 0 {
		c.MaxOpenConns = 10
	}
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = 5
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = time.Hour
	}
	if c.DedupToken == nil {
		enabled := true
		c.DedupToken = &enabled
	}
	if c.SyncMode == "" {
		c.SyncMode = SyncModeReplacing
	}
	if c.ToastPolicy == "" {
		if c.SyncMode == SyncModeAppendOnly {
			c.ToastPolicy = ToastPolicyAllow
		} else {
			c.ToastPolicy = ToastPolicyError
		}
	}
	if c.TruncatePolicy == "" {
		c.TruncatePolicy = TruncatePolicyIgnore
	}
	if c.NullPolicy == "" {
		c.NullPolicy = NullPolicyDefault
	}
	if c.SchemaEvolution.Mode == "" {
		c.SchemaEvolution.Mode = SchemaEvolutionIgnore
	}
	c.MetadataColumns.SetDefault()
	c.Batch.SetDefault()
	c.Retry.SetDefault()
	c.Spill.SetDefault()

	if c.DLQ.Enabled && c.DLQ.Database == "" {
		c.DLQ.Database = c.Database
	}
	if c.DLQ.RetentionDays == 0 {
		c.DLQ.RetentionDays = DefaultDLQRetentionDays
	}
}

// SetDefault fills default metadata column names.
func (m *MetadataColumnsConfig) SetDefault() {
	if m.Version == "" {
		m.Version = "_version"
	}
	if m.IsDeleted == "" {
		m.IsDeleted = "_is_deleted"
	}
	if m.Operation == "" {
		m.Operation = "_op"
	}
	if m.LSN == "" {
		m.LSN = "_lsn"
	}
	if m.CommitLSN == "" {
		m.CommitLSN = "_commit_lsn"
	}
	if m.XID == "" {
		m.XID = "_xid"
	}
	if m.EventTime == "" {
		m.EventTime = "_event_time"
	}
}

// Validate validates the ClickHouse configuration.
func (c *ClickHouseConfig) Validate() error {
	var err error
	if len(c.Addresses) == 0 {
		err = errors.Join(err, errors.New("clickhouse.addresses cannot be empty"))
	}
	for i, addr := range c.Addresses {
		if strings.TrimSpace(addr) == "" {
			err = errors.Join(err, fmt.Errorf("clickhouse.addresses[%d] cannot be empty", i))
		}
	}
	if strings.TrimSpace(c.Database) == "" {
		err = errors.Join(err, errors.New("clickhouse.database cannot be empty"))
	}
	switch c.Protocol {
	case ProtocolNative, ProtocolHTTP:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.protocol must be 'native' or 'http', got %q", c.Protocol))
	}
	switch c.Compression {
	case CompressionLZ4, CompressionZSTD, CompressionGZIP, CompressionNone:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.compression must be 'lz4', 'zstd', 'gzip', or 'none', got %q", c.Compression))
	}
	if c.DialTimeout <= 0 {
		err = errors.Join(err, errors.New("clickhouse.dialTimeout must be greater than 0"))
	}
	if c.ReadTimeout <= 0 {
		err = errors.Join(err, errors.New("clickhouse.readTimeout must be greater than 0"))
	}
	if c.MaxOpenConns <= 0 {
		err = errors.Join(err, errors.New("clickhouse.maxOpenConns must be greater than 0"))
	}
	if c.MaxIdleConns < 0 {
		err = errors.Join(err, errors.New("clickhouse.maxIdleConns must be >= 0"))
	}
	if cErr := validateSyncMode("clickhouse.syncMode", c.SyncMode); cErr != nil {
		err = errors.Join(err, cErr)
	}
	if cErr := validateToastPolicy("clickhouse.toastPolicy", c.ToastPolicy); cErr != nil {
		err = errors.Join(err, cErr)
	}
	if cErr := validateTruncatePolicy("clickhouse.truncatePolicy", c.TruncatePolicy); cErr != nil {
		err = errors.Join(err, cErr)
	}
	switch c.NullPolicy {
	case NullPolicyDefault, NullPolicyError:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.nullPolicy must be 'default' or 'error', got %q", c.NullPolicy))
	}
	switch c.SchemaEvolution.Mode {
	case SchemaEvolutionIgnore, SchemaEvolutionStrict, SchemaEvolutionAddColumn:
	default:
		err = errors.Join(err, fmt.Errorf("clickhouse.schemaEvolution.mode must be 'ignore', 'strict', or 'add_column', got %q", c.SchemaEvolution.Mode))
	}
	if isTruthySetting(c.Settings["async_insert"]) && isFalsyOrUnsetSetting(c.Settings["wait_for_async_insert"]) {
		err = errors.Join(err, errors.New("clickhouse.settings.async_insert=1 requires wait_for_async_insert=1 to preserve at-least-once guarantees"))
	}
	if c.DLQ.Enabled && strings.TrimSpace(c.DLQ.Table) == "" {
		err = errors.Join(err, errors.New("clickhouse.dlq.table cannot be empty when dlq is enabled"))
	}
	if c.DLQ.RetentionDays < -1 {
		err = errors.Join(err, fmt.Errorf("clickhouse.dlq.retentionDays must be a positive number of days or -1 (no TTL), got %d", c.DLQ.RetentionDays))
	}
	if c.Retry.OnPermanentError == PermanentErrorDLQ && !c.DLQ.Enabled {
		err = errors.Join(err, errors.New("clickhouse.dlq.enabled must be true when clickhouse.retry.onPermanentError is 'dlq'"))
	}

	err = errors.Join(err, c.Batch.Validate(), c.Retry.Validate(), c.validateSpill())
	for key, rule := range c.TableMapping {
		if tErr := rule.Validate(key); tErr != nil {
			err = errors.Join(err, tErr)
		}
	}
	return err
}

func validateSyncMode(field string, m SyncMode) error {
	switch m {
	case SyncModeReplacing, SyncModeAppendOnly:
		return nil
	default:
		return fmt.Errorf("%s must be 'replacing' or 'append_only', got %q", field, m)
	}
}

func validateToastPolicy(field string, p ToastPolicy) error {
	switch p {
	case ToastPolicyError, ToastPolicyWarnAndSkip, ToastPolicyAllow:
		return nil
	default:
		return fmt.Errorf("%s must be 'error', 'warn_and_skip', or 'allow', got %q", field, p)
	}
}

func validateTruncatePolicy(field string, p TruncatePolicy) error {
	switch p {
	case TruncatePolicyIgnore, TruncatePolicyTruncateTable, TruncatePolicyCustom:
		return nil
	default:
		return fmt.Errorf("%s must be 'ignore', 'truncate_table', or 'custom', got %q", field, p)
	}
}

func isTruthySetting(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int:
		return x != 0
	case int64:
		return x != 0
	case uint64:
		return x != 0
	case float64:
		return x != 0
	case string:
		s := strings.TrimSpace(strings.ToLower(x))
		return s == "1" || s == "true"
	default:
		return false
	}
}

func isFalsyOrUnsetSetting(v any) bool {
	if v == nil {
		return true
	}
	return !isTruthySetting(v)
}
