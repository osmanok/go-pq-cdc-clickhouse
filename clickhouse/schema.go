package clickhouse

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// ColumnInfo describes a writable column in a ClickHouse table.
type ColumnInfo struct {
	Name        string
	Type        string
	DefaultKind string
	BaseType    string
	Nullable    bool
}

// TableSchema holds cached column metadata for a ClickHouse table.
type TableSchema struct {
	Database  string
	Table     string
	Columns   []ColumnInfo
	ColumnMap map[string]ColumnInfo
}

// SchemaInspector queries and caches ClickHouse system.columns metadata.
type SchemaInspector struct {
	client Client
	mu     sync.RWMutex
	cache  map[string]*TableSchema
}

// NewSchemaInspector creates a SchemaInspector backed by the given ClickHouse client.
func NewSchemaInspector(client Client) *SchemaInspector {
	return &SchemaInspector{
		client: client,
		cache:  make(map[string]*TableSchema),
	}
}

// Get returns the cached TableSchema for database.table, querying system.columns if missing.
func (s *SchemaInspector) Get(ctx context.Context, database, table string) (*TableSchema, error) {
	key := database + "." + table

	s.mu.RLock()
	cached, ok := s.cache[key]
	s.mu.RUnlock()
	if ok {
		return cached, nil
	}

	return s.Refresh(ctx, database, table)
}

// Invalidate removes any cached schema entry for database.table.
func (s *SchemaInspector) Invalidate(database, table string) {
	s.mu.Lock()
	delete(s.cache, database+"."+table)
	s.mu.Unlock()
}

// Refresh forces a fresh query to system.columns for database.table.
func (s *SchemaInspector) Refresh(ctx context.Context, database, table string) (*TableSchema, error) {
	const query = `
		SELECT name, type, default_kind
		FROM system.columns
		WHERE database = ? AND table = ?
		  AND default_kind NOT IN ('MATERIALIZED', 'ALIAS', 'EPHEMERAL')
		ORDER BY position
	`

	rows, err := s.client.Query(ctx, query, database, table)
	if err != nil {
		return nil, fmt.Errorf("query system.columns for %s.%s: %w", database, table, err)
	}
	defer func() { _ = rows.Close() }()

	schema := &TableSchema{
		Database:  database,
		Table:     table,
		ColumnMap: make(map[string]ColumnInfo),
	}

	for rows.Next() {
		var col ColumnInfo
		if err := rows.Scan(&col.Name, &col.Type, &col.DefaultKind); err != nil {
			return nil, fmt.Errorf("scan system.columns for %s.%s: %w", database, table, err)
		}
		col.BaseType, col.Nullable = UnwrapColumnType(col.Type)
		schema.Columns = append(schema.Columns, col)
		schema.ColumnMap[col.Name] = col
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate system.columns for %s.%s: %w", database, table, err)
	}

	if len(schema.Columns) == 0 {
		return nil, fmt.Errorf("clickhouse table %s.%s not found or has no insertable columns", database, table)
	}

	s.mu.Lock()
	s.cache[database+"."+table] = schema
	s.mu.Unlock()

	return schema, nil
}

// UnwrapColumnType strips LowCardinality(...) and Nullable(...) wrappers from a
// ClickHouse type declaration and reports whether the outer type allows NULLs.
func UnwrapColumnType(chType string) (baseType string, nullable bool) {
	t := strings.TrimSpace(chType)
	for {
		switch {
		case strings.HasPrefix(t, "LowCardinality(") && strings.HasSuffix(t, ")"):
			t = strings.TrimSpace(t[len("LowCardinality(") : len(t)-1])
		case strings.HasPrefix(t, "Nullable(") && strings.HasSuffix(t, ")"):
			nullable = true
			t = strings.TrimSpace(t[len("Nullable(") : len(t)-1])
		default:
			return t, nullable
		}
	}
}
