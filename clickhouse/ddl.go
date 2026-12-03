package clickhouse

import (
	"context"
	"fmt"
	"strings"

	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
)

// PGColumnInfo describes a PostgreSQL table column retrieved via pg_catalog or *format.Relation.
type PGColumnInfo struct {
	Name         string
	OID          uint32
	TypeModifier int32
	NotNull      bool
	IsPrimaryKey bool
}

// PGTableInfo describes a PostgreSQL table's columns and primary key order.
type PGTableInfo struct {
	Schema      string
	Table       string
	Columns     []PGColumnInfo
	PrimaryKeys []string
}

// CreateTableOptions configures ClickHouse CREATE TABLE DDL generation.
type CreateTableOptions struct {
	Database        string
	Table           string
	Cluster         string
	SyncMode        config.SyncMode
	Replicated      bool
	ZooKeeperPath   string
	ReplicaName     string
	MetadataColumns config.MetadataColumnsConfig
	Rule            config.ResolvedTableRule
	Source          *PGTableInfo
}

// PGTypeToClickHouse maps a PostgreSQL type OID and typmod to a ClickHouse column type.
func PGTypeToClickHouse(oid uint32, typeMod int32, nullable bool) string {
	var chType string
	var isArray bool

	switch oid {
	case pgtype.Int2OID:
		chType = "Int16"
	case pgtype.Int4OID:
		chType = "Int32"
	case pgtype.Int8OID:
		chType = "Int64"
	case pgtype.Float4OID:
		chType = "Float32"
	case pgtype.Float8OID:
		chType = "Float64"
	case pgtype.NumericOID:
		if typeMod > 4 {
			prec := ((typeMod - 4) >> 16) & 0xffff
			scale := (typeMod - 4) & 0xffff
			if prec >= 1 && prec <= 76 && scale >= 0 && scale <= prec {
				chType = fmt.Sprintf("Decimal(%d, %d)", prec, scale)
			} else {
				chType = "String"
			}
		} else {
			chType = "String"
		}
	case pgtype.BoolOID:
		chType = "Bool"
	case pgtype.UUIDOID:
		chType = "UUID"
	case pgtype.DateOID:
		chType = "Date32"
	case pgtype.TimestampOID:
		chType = "DateTime64(6)"
	case pgtype.TimestamptzOID:
		chType = "DateTime64(6, 'UTC')"
	case pgtype.InetOID, pgtype.CIDROID:
		chType = "String"
	case pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID, pgtype.ByteaOID,
		pgtype.TimeOID, 1266 /* timetz */, pgtype.IntervalOID, pgtype.JSONOID, pgtype.JSONBOID:
		chType = "String"

	// Array OIDs
	case pgtype.Int2ArrayOID:
		chType, isArray = "Array(Int16)", true
	case pgtype.Int4ArrayOID:
		chType, isArray = "Array(Int32)", true
	case pgtype.Int8ArrayOID:
		chType, isArray = "Array(Int64)", true
	case pgtype.Float4ArrayOID:
		chType, isArray = "Array(Float32)", true
	case pgtype.Float8ArrayOID:
		chType, isArray = "Array(Float64)", true
	case pgtype.BoolArrayOID:
		chType, isArray = "Array(Bool)", true
	case pgtype.UUIDArrayOID:
		chType, isArray = "Array(UUID)", true
	case pgtype.DateArrayOID:
		chType, isArray = "Array(Date32)", true
	case pgtype.TimestampArrayOID:
		chType, isArray = "Array(DateTime64(6))", true
	case pgtype.TimestamptzArrayOID:
		chType, isArray = "Array(DateTime64(6, 'UTC'))", true
	case pgtype.TextArrayOID, pgtype.VarcharArrayOID, 1014 /* bpchar[] */, pgtype.JSONBArrayOID, 199 /* json[] */ :
		chType, isArray = "Array(String)", true
	default:
		chType = "String"
	}

	if nullable && !isArray {
		return "Nullable(" + chType + ")"
	}
	return chType
}

// IntrospectPGTable queries PostgreSQL pg_catalog for table columns and primary key metadata.
func IntrospectPGTable(ctx context.Context, dsn, schema, table string) (*PGTableInfo, error) {
	if schema == "" {
		schema = "public"
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect postgres for schema introspection: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	const query = `
		SELECT
			a.attname,
			a.atttypid::bigint,
			a.atttypmod,
			a.attnotnull,
			COALESCE(
				(SELECT ord::int
				 FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
				 WHERE k.attnum = a.attnum
				 LIMIT 1),
				0
			) AS pk_pos
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
		WHERE n.nspname = $1
		  AND c.relname = $2
		  AND a.attnum > 0
		  AND NOT a.attisdropped
		ORDER BY a.attnum
	`

	rows, err := conn.Query(ctx, query, schema, table)
	if err != nil {
		return nil, fmt.Errorf("query pg_attribute for %s.%s: %w", schema, table, err)
	}
	defer rows.Close()

	info := &PGTableInfo{
		Schema: schema,
		Table:  table,
	}

	type pkCol struct {
		name string
		pos  int
	}
	var pks []pkCol

	for rows.Next() {
		var (
			name    string
			oid64   int64
			typeMod int32
			notNull bool
			pkPos   int
		)
		if err := rows.Scan(&name, &oid64, &typeMod, &notNull, &pkPos); err != nil {
			return nil, fmt.Errorf("scan pg_attribute for %s.%s: %w", schema, table, err)
		}
		isPK := pkPos > 0
		info.Columns = append(info.Columns, PGColumnInfo{
			Name:         name,
			OID:          uint32(oid64),
			TypeModifier: typeMod,
			NotNull:      notNull,
			IsPrimaryKey: isPK,
		})
		if isPK {
			pks = append(pks, pkCol{name: name, pos: pkPos})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pg_attribute for %s.%s: %w", schema, table, err)
	}
	if len(info.Columns) == 0 {
		return nil, fmt.Errorf("postgresql table %s.%s not found or has no columns", schema, table)
	}

	// Sort primary keys by index key position (1-based)
	for i := 0; i < len(pks); i++ {
		for j := i + 1; j < len(pks); j++ {
			if pks[j].pos < pks[i].pos {
				pks[i], pks[j] = pks[j], pks[i]
			}
		}
	}
	for _, pk := range pks {
		info.PrimaryKeys = append(info.PrimaryKeys, pk.name)
	}

	return info, nil
}

// GenerateCreateTableDDL generates a ClickHouse CREATE TABLE IF NOT EXISTS statement
// for a PostgreSQL source table.
func GenerateCreateTableDDL(opts CreateTableOptions) string {
	meta := opts.MetadataColumns
	meta.SetDefault()

	db := opts.Database
	if db == "" {
		db = opts.Rule.Database
	}
	tbl := opts.Table
	if tbl == "" {
		tbl = opts.Rule.Table
	}
	syncMode := opts.SyncMode
	if syncMode == "" {
		syncMode = opts.Rule.SyncMode
	}
	if syncMode == "" {
		syncMode = config.SyncModeReplacing
	}

	pks := opts.Rule.PrimaryKey
	if len(pks) == 0 && opts.Source != nil {
		pks = opts.Source.PrimaryKeys
	}
	pkSet := make(map[string]struct{}, len(pks))
	for _, pk := range pks {
		pkSet[pk] = struct{}{}
	}

	var colLines []string
	if opts.Source != nil {
		for _, col := range opts.Source.Columns {
			if _, excluded := opts.Rule.ExcludeColumns[col.Name]; excluded {
				continue
			}
			targetName := mapColumnName(col.Name, opts.Rule.ColumnMapping)
			_, isPK := pkSet[col.Name]
			nullable := !col.NotNull && !isPK
			if syncMode == config.SyncModeAppendOnly && !isPK {
				nullable = true
			}
			chType := PGTypeToClickHouse(col.OID, col.TypeModifier, nullable)
			colLines = append(colLines, fmt.Sprintf("    %s %s", ddlIdent(targetName), chType))
		}
	}

	if syncMode == config.SyncModeAppendOnly {
		if meta.Operation != "" {
			colLines = append(colLines, fmt.Sprintf("    %s LowCardinality(String)", ddlIdent(meta.Operation)))
		}
		if meta.LSN != "" {
			colLines = append(colLines, fmt.Sprintf("    %s UInt64", ddlIdent(meta.LSN)))
		}
		if meta.CommitLSN != "" {
			colLines = append(colLines, fmt.Sprintf("    %s UInt64", ddlIdent(meta.CommitLSN)))
		}
		if meta.XID != "" {
			colLines = append(colLines, fmt.Sprintf("    %s UInt32", ddlIdent(meta.XID)))
		}
		if meta.EventTime != "" {
			colLines = append(colLines, fmt.Sprintf("    %s DateTime64(6, 'UTC')", ddlIdent(meta.EventTime)))
		}
	} else {
		colLines = append(colLines, fmt.Sprintf("    %s UInt64", ddlIdent(meta.Version)))
		colLines = append(colLines, fmt.Sprintf("    %s UInt8", ddlIdent(meta.IsDeleted)))
	}

	ingestedCol := meta.IngestedAt
	if ingestedCol == "" {
		ingestedCol = "_ingested_at"
	}
	colLines = append(colLines, fmt.Sprintf("    %s DateTime64(3, 'UTC') DEFAULT now64(3)", ddlIdent(ingestedCol)))

	mappedPKs := make([]string, 0, len(pks))
	for _, pk := range pks {
		if _, excluded := opts.Rule.ExcludeColumns[pk]; excluded {
			continue
		}
		mappedPKs = append(mappedPKs, ddlIdent(mapColumnName(pk, opts.Rule.ColumnMapping)))
	}

	var orderBy string
	switch syncMode {
	case config.SyncModeAppendOnly:
		parts := make([]string, 0, len(mappedPKs)+2)
		if meta.EventTime != "" {
			parts = append(parts, ddlIdent(meta.EventTime))
		}
		parts = append(parts, mappedPKs...)
		if meta.LSN != "" {
			parts = append(parts, ddlIdent(meta.LSN))
		}
		if len(parts) == 0 {
			orderBy = "tuple()"
		} else {
			orderBy = "(" + strings.Join(parts, ", ") + ")"
		}
	default:
		if len(mappedPKs) == 0 {
			orderBy = "tuple()"
		} else {
			orderBy = "(" + strings.Join(mappedPKs, ", ") + ")"
		}
	}

	var engine string
	zkPath := opts.ZooKeeperPath
	if zkPath == "" {
		zkPath = fmt.Sprintf("/clickhouse/tables/{shard}/%s/%s", db, tbl)
	}
	replicaName := opts.ReplicaName
	if replicaName == "" {
		replicaName = "{replica}"
	}

	if syncMode == config.SyncModeAppendOnly {
		if opts.Replicated {
			engine = fmt.Sprintf("ReplicatedMergeTree('%s', '%s')", zkPath, replicaName)
		} else {
			engine = "MergeTree()"
		}
	} else {
		if opts.Replicated {
			engine = fmt.Sprintf("ReplicatedReplacingMergeTree('%s', '%s', %s, %s)",
				zkPath, replicaName, ddlIdent(meta.Version), ddlIdent(meta.IsDeleted))
		} else {
			engine = fmt.Sprintf("ReplacingMergeTree(%s, %s)", ddlIdent(meta.Version), ddlIdent(meta.IsDeleted))
		}
	}

	var b strings.Builder
	b.WriteString("CREATE TABLE IF NOT EXISTS ")
	b.WriteString(ddlIdent(db))
	b.WriteByte('.')
	b.WriteString(ddlIdent(tbl))
	if strings.TrimSpace(opts.Cluster) != "" {
		b.WriteString(" ON CLUSTER ")
		b.WriteString(ddlIdent(opts.Cluster))
	}
	b.WriteString("\n(\n")
	b.WriteString(strings.Join(colLines, ",\n"))
	b.WriteString("\n)\nENGINE = ")
	b.WriteString(engine)
	if syncMode == config.SyncModeAppendOnly && meta.EventTime != "" {
		b.WriteString("\nPARTITION BY toYYYYMM(")
		b.WriteString(ddlIdent(meta.EventTime))
		b.WriteByte(')')
	}
	b.WriteString("\nORDER BY ")
	b.WriteString(orderBy)
	b.WriteByte(';')

	return b.String()
}

// GenerateDistributedTableDDL generates a ClickHouse Distributed table DDL wrapping a local table.
func GenerateDistributedTableDDL(database, localTable, distributedTable, cluster, shardingKey string) string {
	if shardingKey == "" {
		shardingKey = "rand()"
	}
	var b strings.Builder
	b.WriteString("CREATE TABLE IF NOT EXISTS ")
	b.WriteString(ddlIdent(database))
	b.WriteByte('.')
	b.WriteString(ddlIdent(distributedTable))
	if strings.TrimSpace(cluster) != "" {
		b.WriteString(" ON CLUSTER ")
		b.WriteString(ddlIdent(cluster))
	}
	b.WriteString(" AS ")
	b.WriteString(ddlIdent(database))
	b.WriteByte('.')
	b.WriteString(ddlIdent(localTable))
	b.WriteString("\nENGINE = Distributed(")
	b.WriteString(ddlIdent(cluster))
	b.WriteString(", ")
	b.WriteString(ddlIdent(database))
	b.WriteString(", ")
	b.WriteString(ddlIdent(localTable))
	b.WriteString(", ")
	b.WriteString(shardingKey)
	b.WriteString(");")
	return b.String()
}

// GenerateAddColumnDDL generates an additive ALTER TABLE ... ADD COLUMN IF NOT EXISTS statement.
func GenerateAddColumnDDL(database, table, cluster, colName, chType string) string {
	trimmed := strings.TrimSpace(chType)
	if !strings.HasPrefix(trimmed, "Array(") && !strings.HasPrefix(trimmed, "Nullable(") && !strings.HasPrefix(trimmed, "LowCardinality(") {
		trimmed = "Nullable(" + trimmed + ")"
	}
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(ddlIdent(database))
	b.WriteByte('.')
	b.WriteString(ddlIdent(table))
	if strings.TrimSpace(cluster) != "" {
		b.WriteString(" ON CLUSTER ")
		b.WriteString(ddlIdent(cluster))
	}
	b.WriteString(" ADD COLUMN IF NOT EXISTS ")
	b.WriteString(ddlIdent(colName))
	b.WriteByte(' ')
	b.WriteString(trimmed)
	return b.String()
}

// HandleRelationSchemaEvolution enforces schemaEvolution.mode ("ignore", "strict", or "add_column")
// when a *format.Relation message arrives from PostgreSQL.
func HandleRelationSchemaEvolution(
	ctx context.Context,
	inspector *SchemaInspector,
	client Client,
	rel *format.Relation,
	rule config.ResolvedTableRule,
	cfg config.ClickHouseConfig,
) error {
	if rel == nil || inspector == nil {
		return nil
	}
	mode := cfg.SchemaEvolution.Mode
	if mode == "" || mode == config.SchemaEvolutionIgnore {
		return nil
	}

	mappedPGCols := make(map[string]PGColumnInfo, len(rel.Columns))
	for _, col := range rel.Columns {
		if _, excluded := rule.ExcludeColumns[col.Name]; excluded {
			continue
		}
		targetName := mapColumnName(col.Name, rule.ColumnMapping)
		mappedPGCols[targetName] = PGColumnInfo{
			Name:         col.Name,
			OID:          col.DataType,
			TypeModifier: int32(col.TypeModifier),
			IsPrimaryKey: col.Flags&1 == 1,
		}
	}

	switch mode {
	case config.SchemaEvolutionStrict:
		chSchema, err := inspector.Refresh(ctx, rule.Database, rule.Table)
		if err != nil {
			return err
		}
		for targetCol := range mappedPGCols {
			if _, exists := chSchema.ColumnMap[targetCol]; !exists {
				return fmt.Errorf("schema drift (strict): column %q added in PostgreSQL %s.%s is missing in ClickHouse %s.%s",
					targetCol, rel.Namespace, rel.Name, rule.Database, rule.Table)
			}
		}
		metaCols := metadataColumnSet(cfg.MetadataColumns)
		for _, chCol := range chSchema.Columns {
			if _, isMeta := metaCols[chCol.Name]; isMeta {
				continue
			}
			if _, exists := mappedPGCols[chCol.Name]; !exists {
				return fmt.Errorf("schema drift (strict): ClickHouse column %q in %s.%s is missing from PostgreSQL %s.%s",
					chCol.Name, rule.Database, rule.Table, rel.Namespace, rel.Name)
			}
		}
		return nil

	case config.SchemaEvolutionAddColumn:
		chSchema, err := inspector.Get(ctx, rule.Database, rule.Table)
		if err != nil {
			return err
		}
		missing := findMissingColumns(rel.Columns, rule, chSchema)
		if len(missing) == 0 {
			return nil
		}

		// Refresh once to confirm the column is genuinely absent in ClickHouse.
		chSchema, err = inspector.Refresh(ctx, rule.Database, rule.Table)
		if err != nil {
			return err
		}
		missing = findMissingColumns(rel.Columns, rule, chSchema)
		if len(missing) == 0 {
			return nil
		}

		for _, item := range missing {
			chType := PGTypeToClickHouse(item.oid, item.typeMod, true)
			ddl := GenerateAddColumnDDL(rule.Database, rule.Table, cfg.Cluster, item.targetName, chType)
			if err := client.Exec(ctx, ddl); err != nil {
				return fmt.Errorf("schema evolution add_column %s.%s.%s: %w", rule.Database, rule.Table, item.targetName, err)
			}
		}
		_, err = inspector.Refresh(ctx, rule.Database, rule.Table)
		return err

	default:
		return nil
	}
}

type missingColumn struct {
	targetName string
	oid        uint32
	typeMod    int32
}

func findMissingColumns(pgCols []tuple.RelationColumn, rule config.ResolvedTableRule, chSchema *TableSchema) []missingColumn {
	var missing []missingColumn
	for _, col := range pgCols {
		if _, excluded := rule.ExcludeColumns[col.Name]; excluded {
			continue
		}
		targetName := mapColumnName(col.Name, rule.ColumnMapping)
		if _, exists := chSchema.ColumnMap[targetName]; !exists {
			missing = append(missing, missingColumn{
				targetName: targetName,
				oid:        col.DataType,
				typeMod:    int32(col.TypeModifier),
			})
		}
	}
	return missing
}

func metadataColumnSet(meta config.MetadataColumnsConfig) map[string]struct{} {
	set := map[string]struct{}{"_ingested_at": {}}
	for _, name := range []string{
		meta.Version, meta.IsDeleted, meta.Operation,
		meta.LSN, meta.CommitLSN, meta.XID, meta.EventTime, meta.IngestedAt,
	} {
		if name != "" {
			set[name] = struct{}{}
		}
	}
	return set
}

func mapColumnName(pgName string, mapping map[string]string) string {
	if mapped, ok := mapping[pgName]; ok && mapped != "" {
		return mapped
	}
	return pgName
}

func ddlIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}
