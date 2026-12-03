package clickhouse

import (
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/shopspring/decimal"
)

// AppendColumn encodes a batch column using typed slice batch.Column(i).Append(...)
// for scalar and Nullable(T) types, falling back to per-row AppendRow for Array/JSON/custom types.
func AppendColumn(chCol driver.BatchColumn, col ColumnInfo, actions []Action, cfg config.ClickHouseConfig) error {
	baseType, nullable := col.BaseType, col.Nullable
	if baseType == "" {
		baseType, nullable = UnwrapColumnType(col.Type)
	}

	switch {
	case baseType == "Int8":
		return appendTypedColumn[int8](chCol, col, nullable, actions, cfg)
	case baseType == "Int16":
		return appendTypedColumn[int16](chCol, col, nullable, actions, cfg)
	case baseType == "Int32":
		return appendTypedColumn[int32](chCol, col, nullable, actions, cfg)
	case baseType == "Int64":
		return appendTypedColumn[int64](chCol, col, nullable, actions, cfg)
	case baseType == "UInt8":
		return appendTypedColumn[uint8](chCol, col, nullable, actions, cfg)
	case baseType == "UInt16":
		return appendTypedColumn[uint16](chCol, col, nullable, actions, cfg)
	case baseType == "UInt32":
		return appendTypedColumn[uint32](chCol, col, nullable, actions, cfg)
	case baseType == "UInt64":
		return appendTypedColumn[uint64](chCol, col, nullable, actions, cfg)
	case baseType == "Float32":
		return appendTypedColumn[float32](chCol, col, nullable, actions, cfg)
	case baseType == "Float64":
		return appendTypedColumn[float64](chCol, col, nullable, actions, cfg)
	case baseType == "Bool":
		return appendTypedColumn[bool](chCol, col, nullable, actions, cfg)
	case strings.HasPrefix(baseType, "Decimal"):
		return appendTypedColumn[decimal.Decimal](chCol, col, nullable, actions, cfg)
	case baseType == "UUID":
		return appendTypedColumn[uuid.UUID](chCol, col, nullable, actions, cfg)
	case baseType == "Date" || baseType == "Date32" ||
		baseType == "DateTime" || strings.HasPrefix(baseType, "DateTime(") ||
		strings.HasPrefix(baseType, "DateTime64"):
		return appendTypedColumn[time.Time](chCol, col, nullable, actions, cfg)
	case baseType == "IPv4" || baseType == "IPv6":
		return appendTypedColumn[net.IP](chCol, col, nullable, actions, cfg)
	case baseType == "String" || strings.HasPrefix(baseType, "FixedString(") ||
		strings.HasPrefix(baseType, "Enum8(") || strings.HasPrefix(baseType, "Enum16("):
		return appendTypedColumn[string](chCol, col, nullable, actions, cfg)
	default:
		for rowIdx, action := range actions {
			rawVal := ExtractColumnRawValue(action, col.Name, cfg.MetadataColumns)
			converted, err := ConvertValue(rawVal, col.Type, action.IsDelete, cfg.NullPolicy)
			if err != nil {
				return fmt.Errorf("row %d: %w", rowIdx, err)
			}
			if err := chCol.AppendRow(converted); err != nil {
				return fmt.Errorf("append row %d: %w", rowIdx, err)
			}
		}
		return nil
	}
}

// ExtractColumnRawValue fetches the column value from action.Values or falls back
// to the metadata columns (_version, _is_deleted) taken from action.Version and
// action.IsDelete.
func ExtractColumnRawValue(action Action, colName string, meta config.MetadataColumnsConfig) any {
	if rawVal, exists := action.Values[colName]; exists {
		return rawVal
	}
	switch colName {
	case meta.Version:
		return action.Version
	case meta.IsDeleted:
		if action.IsDelete {
			return uint8(1)
		}
		return uint8(0)
	default:
		return nil
	}
}

func appendTypedColumn[T any](
	chCol driver.BatchColumn,
	col ColumnInfo,
	nullable bool,
	actions []Action,
	cfg config.ClickHouseConfig,
) error {
	if nullable {
		slice := make([]*T, len(actions))
		for i, action := range actions {
			rawVal := ExtractColumnRawValue(action, col.Name, cfg.MetadataColumns)
			converted, err := ConvertValue(rawVal, col.Type, action.IsDelete, cfg.NullPolicy)
			if err != nil {
				return fmt.Errorf("row %d: %w", i, err)
			}
			if converted == nil {
				continue
			}
			v, ok := converted.(T)
			if !ok {
				return fmt.Errorf("row %d: converted type %T does not match expected %T", i, converted, *new(T))
			}
			slice[i] = &v
		}
		return chCol.Append(slice)
	}

	slice := make([]T, len(actions))
	for i, action := range actions {
		rawVal := ExtractColumnRawValue(action, col.Name, cfg.MetadataColumns)
		converted, err := ConvertValue(rawVal, col.Type, action.IsDelete, cfg.NullPolicy)
		if err != nil {
			return fmt.Errorf("row %d: %w", i, err)
		}
		v, ok := converted.(T)
		if !ok {
			return fmt.Errorf("row %d: converted type %T does not match expected %T", i, converted, *new(T))
		}
		slice[i] = v
	}
	return chCol.Append(slice)
}
