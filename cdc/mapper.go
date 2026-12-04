package cdc

import (
	"bytes"
	"fmt"
	"maps"
	"reflect"
	"time"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
)

// Mapper transforms a normalized PostgreSQL CDC/Snapshot event into zero, one,
// or multiple ClickHouse actions. Returning (nil, nil) or an empty slice skips
// the event cleanly while still advancing the LSN acknowledgment watermark.
type Mapper func(event *Message) ([]clickhouse.Action, error)

// DefaultMapper routes each table event to either replacing or append_only
// mapping based on its resolved TableRuleConfig.
func DefaultMapper(cfg *config.ClickHouseConfig, log logger.Logger) Mapper {
	return DefaultMapperWithMetrics(cfg, log, nil)
}

// DefaultMapperWithMetrics constructs a DefaultMapper that also records PK split and TOAST metrics.
func DefaultMapperWithMetrics(cfg *config.ClickHouseConfig, log logger.Logger, m *metric.Metrics) Mapper {
	return func(event *Message) ([]clickhouse.Action, error) {
		if event == nil {
			return nil, nil
		}

		if event.Operation == OperationTruncate {
			return mapTruncate(cfg, event), nil
		}

		rule, ok := cfg.ResolveTableRule(event.Schema, event.Table)
		if !ok {
			return nil, nil
		}

		switch rule.SyncMode {
		case config.SyncModeAppendOnly:
			return mapAppendOnly(cfg, rule, event)
		default:
			return mapReplacing(rule, event, log, m)
		}
	}
}

// replacingRow builds one ReplacingMergeTree(_version, _is_deleted) row.
func replacingRow(rule config.ResolvedTableRule, event *Message, src map[string]any, version uint64, isDelete bool) clickhouse.Action {
	return clickhouse.Action{
		Type:      clickhouse.ActionInsert,
		Database:  rule.Database,
		Table:     rule.Table,
		Operation: string(event.Operation),
		EventTime: event.EventTime,
		Values:    transformRow(src, rule),
		Version:   version,
		IsDelete:  isDelete,
	}
}

func mapReplacing(rule config.ResolvedTableRule, event *Message, log logger.Logger, m *metric.Metrics) ([]clickhouse.Action, error) {
	switch event.Operation {
	case OperationSnapshot:
		// Version 0: any WAL event (LSN > 0) supersedes snapshot state.
		return []clickhouse.Action{replacingRow(rule, event, event.NewData, 0, false)}, nil

	case OperationInsert:
		return []clickhouse.Action{replacingRow(rule, event, event.NewData, uint64(event.LSN), false)}, nil

	case OperationUpdate:
		unchangedToast := filterExcludedColumns(event.UnchangedToastColumns, rule.ExcludeColumns)
		if len(unchangedToast) > 0 {
			switch rule.ToastPolicy {
			case config.ToastPolicyError:
				m.IncToastEvent(rule.Database, rule.Table, "error")
				return nil, fmt.Errorf(
					"table %s.%s has unchanged TOAST columns %v; enable REPLICA IDENTITY FULL on PostgreSQL or set toastPolicy: allow",
					event.Schema, event.Table, unchangedToast,
				)
			case config.ToastPolicyWarnAndSkip:
				m.IncToastEvent(rule.Database, rule.Table, "skipped")
				if log != nil {
					log.Warn("skipping update with unchanged TOAST columns",
						"schema", event.Schema,
						"table", event.Table,
						"columns", unchangedToast,
						"lsn", event.LSN.String(),
					)
				}
				return nil, nil
			case config.ToastPolicyAllow:
				m.IncToastEvent(rule.Database, rule.Table, "allowed")
			}
		}

		version := uint64(event.LSN)
		if pkChanged(rule, event) {
			// The old sorting key gets a tombstone, the new one an upsert. The
			// tombstone is one version lower, so the upsert wins in any write
			// order (a spilled batch is replayed unordered). With REPLICA
			// IDENTITY FULL every column is flagged as a key, so the two keys
			// can be equal. LSN-1 is still above every earlier version of the
			// old key: distinct WAL records are more than one byte apart.
			m.IncPKUpdateSplit(rule.Database, rule.Table)
			return []clickhouse.Action{
				replacingRow(rule, event, event.OldData, version-1, true),
				replacingRow(rule, event, event.NewData, version, false),
			}, nil
		}
		return []clickhouse.Action{replacingRow(rule, event, event.NewData, version, false)}, nil

	case OperationDelete:
		return []clickhouse.Action{replacingRow(rule, event, event.OldData, uint64(event.LSN), true)}, nil

	default:
		return nil, nil
	}
}

func mapAppendOnly(cfg *config.ClickHouseConfig, rule config.ResolvedTableRule, event *Message) ([]clickhouse.Action, error) {
	var src map[string]any
	isDelete := false
	switch event.Operation {
	case OperationSnapshot, OperationInsert, OperationUpdate:
		src = event.NewData
	case OperationDelete:
		src = event.OldData
		isDelete = true
	default:
		return nil, nil
	}

	values := transformRow(src, rule)
	meta := cfg.MetadataColumns
	if meta.Operation != "" {
		values[meta.Operation] = string(event.Operation)
	}
	if meta.LSN != "" {
		values[meta.LSN] = uint64(event.LSN)
	}
	if meta.CommitLSN != "" {
		values[meta.CommitLSN] = uint64(event.CommitLSN)
	}
	if meta.XID != "" {
		values[meta.XID] = event.XID
	}
	if meta.EventTime != "" {
		evTime := event.EventTime
		if evTime.IsZero() {
			evTime = time.Now().UTC()
		}
		values[meta.EventTime] = evTime.UTC()
	}
	if meta.IngestedAt != "" {
		values[meta.IngestedAt] = time.Now().UTC()
	}

	return []clickhouse.Action{{
		Type:      clickhouse.ActionInsert,
		Database:  rule.Database,
		Table:     rule.Table,
		Operation: string(event.Operation),
		EventTime: event.EventTime,
		Values:    values,
		IsDelete:  isDelete,
	}}, nil
}

// mapTruncate emits one ActionTruncate per distinct target table whose rule
// uses truncatePolicy: truncate_table.
func mapTruncate(cfg *config.ClickHouseConfig, event *Message) []clickhouse.Action {
	if len(event.TruncateRelations) == 0 {
		return nil
	}

	actions := make([]clickhouse.Action, 0, len(event.TruncateRelations))
	seen := make(map[string]struct{}, len(event.TruncateRelations))

	for _, rel := range event.TruncateRelations {
		if rel == nil {
			continue
		}
		rule, ok := cfg.ResolveTableRule(rel.Namespace, rel.Name)
		if !ok || rule.TruncatePolicy != config.TruncatePolicyTruncateTable {
			continue
		}
		targetKey := rule.Database + "." + rule.Table
		if _, dup := seen[targetKey]; dup {
			continue
		}
		seen[targetKey] = struct{}{}
		actions = append(actions, clickhouse.Action{
			Type:     clickhouse.ActionTruncate,
			Database: rule.Database,
			Table:    rule.Table,
		})
	}
	return actions
}

func transformRow(src map[string]any, rule config.ResolvedTableRule) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	if len(rule.ExcludeColumns) == 0 && len(rule.ColumnMapping) == 0 {
		return maps.Clone(src)
	}

	out := make(map[string]any, len(src))
	for col, val := range src {
		if _, excluded := rule.ExcludeColumns[col]; excluded {
			continue
		}
		targetCol := col
		if mapped, ok := rule.ColumnMapping[col]; ok && mapped != "" {
			targetCol = mapped
		}
		out[targetCol] = val
	}
	return out
}

func filterExcludedColumns(cols []string, excluded map[string]struct{}) []string {
	if len(cols) == 0 || len(excluded) == 0 {
		return cols
	}
	var filtered []string
	for _, c := range cols {
		if _, skip := excluded[c]; !skip {
			filtered = append(filtered, c)
		}
	}
	return filtered
}

func pkChanged(rule config.ResolvedTableRule, event *Message) bool {
	if len(event.OldData) == 0 || len(event.NewData) == 0 {
		return false
	}

	// The configured key, else the looked-up key, else the relation's key
	// flags. Under REPLICA IDENTITY FULL the flags mark every column, so
	// they would make every UPDATE look like a key change.
	pks := rule.PrimaryKey
	if len(pks) == 0 {
		pks = event.PrimaryKey
	}
	if len(pks) == 0 && (event.Relation == nil || event.Relation.ReplicaID != ReplicaIdentityFull) {
		pks = PrimaryKeys(event.Relation)
	}
	if len(pks) == 0 {
		return false
	}

	for _, pk := range pks {
		oldVal, hasOld := event.OldData[pk]
		newVal, hasNew := event.NewData[pk]
		if !hasOld || !hasNew {
			continue
		}
		if !valuesEqual(oldVal, newVal) {
			return true
		}
	}
	return false
}

func valuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if ba, ok := a.([]byte); ok {
		if bb, ok := b.([]byte); ok {
			return bytes.Equal(ba, bb)
		}
	}
	if ta, ok := a.(time.Time); ok {
		if tb, ok := b.(time.Time); ok {
			return ta.Equal(tb)
		}
	}
	return reflect.DeepEqual(a, b)
}
