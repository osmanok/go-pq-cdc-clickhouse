package config

import (
	"errors"
	"fmt"
	"strings"
)

// TableRuleConfig defines per-table target mapping and policy overrides.
type TableRuleConfig struct {
	Database        string            `json:"database" yaml:"database"`
	Table           string            `json:"table" yaml:"table"`
	SyncMode        SyncMode          `json:"syncMode" yaml:"syncMode"`
	PrimaryKey      []string          `json:"primaryKey" yaml:"primaryKey"`
	ColumnMapping   map[string]string `json:"columnMapping" yaml:"columnMapping"`
	ExcludeColumns  []string          `json:"excludeColumns" yaml:"excludeColumns"`
	ToastPolicy     ToastPolicy       `json:"toastPolicy" yaml:"toastPolicy"`
	TruncatePolicy  TruncatePolicy    `json:"truncatePolicy" yaml:"truncatePolicy"`
	AutoCreateTable bool              `json:"autoCreateTable" yaml:"autoCreateTable"`
}

// Validate checks a single TableRuleConfig entry.
func (t TableRuleConfig) Validate(key string) error {
	var err error
	if strings.TrimSpace(key) == "" {
		err = errors.Join(err, errors.New("clickhouse.tableMapping key cannot be empty"))
	}
	if strings.TrimSpace(t.Table) == "" {
		err = errors.Join(err, fmt.Errorf("clickhouse.tableMapping[%q].table cannot be empty", key))
	}
	if t.SyncMode != "" {
		if sErr := validateSyncMode(fmt.Sprintf("clickhouse.tableMapping[%q].syncMode", key), t.SyncMode); sErr != nil {
			err = errors.Join(err, sErr)
		}
	}
	if t.ToastPolicy != "" {
		if pErr := validateToastPolicy(fmt.Sprintf("clickhouse.tableMapping[%q].toastPolicy", key), t.ToastPolicy); pErr != nil {
			err = errors.Join(err, pErr)
		}
	}
	if t.TruncatePolicy != "" {
		if pErr := validateTruncatePolicy(fmt.Sprintf("clickhouse.tableMapping[%q].truncatePolicy", key), t.TruncatePolicy); pErr != nil {
			err = errors.Join(err, pErr)
		}
	}
	return err
}

// ResolvedTableRule holds the effective rule for a PostgreSQL source table with
// global defaults already merged.
type ResolvedTableRule struct {
	Database       string
	Table          string
	SyncMode       SyncMode
	PrimaryKey     []string
	ColumnMapping  map[string]string
	ExcludeColumns map[string]struct{}
	ToastPolicy    ToastPolicy
	TruncatePolicy TruncatePolicy
}

// ResolveTableRule resolves the ClickHouse target rule for a PostgreSQL schema and table.
// When TableMapping is empty, any source table is mapped 1:1 to ClickHouse using
// global defaults. When TableMapping is non-empty, only explicitly mapped tables
// match (checked as "schema.table", then bare "table" when schema is "public").
func (c *ClickHouseConfig) ResolveTableRule(schema, table string) (ResolvedTableRule, bool) {
	if schema == "" {
		schema = "public"
	}

	var ruleCfg TableRuleConfig
	if len(c.TableMapping) > 0 {
		fullKey := schema + "." + table
		var ok bool
		ruleCfg, ok = c.TableMapping[fullKey]
		if !ok && schema == "public" {
			ruleCfg, ok = c.TableMapping[table]
		}
		if !ok {
			return ResolvedTableRule{}, false
		}
	} else {
		ruleCfg = TableRuleConfig{Table: table}
	}

	resolved := ResolvedTableRule{
		Database:       c.Database,
		Table:          ruleCfg.Table,
		SyncMode:       c.SyncMode,
		PrimaryKey:     ruleCfg.PrimaryKey,
		ColumnMapping:  ruleCfg.ColumnMapping,
		ToastPolicy:    c.ToastPolicy,
		TruncatePolicy: c.TruncatePolicy,
	}

	if ruleCfg.Database != "" {
		resolved.Database = ruleCfg.Database
	}
	if ruleCfg.SyncMode != "" {
		resolved.SyncMode = ruleCfg.SyncMode
		// If the table overrides syncMode without overriding toastPolicy,
		// adjust toastPolicy when global toastPolicy wasn't explicitly customized or
		// matches the opposite mode's default.
		if ruleCfg.ToastPolicy == "" && ruleCfg.SyncMode == SyncModeAppendOnly && c.SyncMode == SyncModeReplacing {
			resolved.ToastPolicy = ToastPolicyAllow
		}
		if ruleCfg.ToastPolicy == "" && ruleCfg.SyncMode == SyncModeReplacing && c.SyncMode == SyncModeAppendOnly {
			resolved.ToastPolicy = ToastPolicyError
		}
	}
	if ruleCfg.ToastPolicy != "" {
		resolved.ToastPolicy = ruleCfg.ToastPolicy
	}
	if ruleCfg.TruncatePolicy != "" {
		resolved.TruncatePolicy = ruleCfg.TruncatePolicy
	}
	if len(ruleCfg.ExcludeColumns) > 0 {
		resolved.ExcludeColumns = make(map[string]struct{}, len(ruleCfg.ExcludeColumns))
		for _, col := range ruleCfg.ExcludeColumns {
			resolved.ExcludeColumns[col] = struct{}{}
		}
	}

	return resolved, true
}
