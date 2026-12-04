package cdc

import (
	"sync"

	"github.com/Trendyol/go-pq-cdc/pq/message/format"
)

// SchemaCache caches PostgreSQL *format.Relation metadata received from the
// replication stream so mappers can inspect primary key flags and column layouts.
type SchemaCache struct {
	mu      sync.RWMutex
	byOID   map[uint32]*format.Relation
	byTable map[string]*format.Relation
}

// NewSchemaCache creates an empty SchemaCache.
func NewSchemaCache() *SchemaCache {
	return &SchemaCache{
		byOID:   make(map[uint32]*format.Relation),
		byTable: make(map[string]*format.Relation),
	}
}

// Put stores or updates a relation definition in the cache.
func (c *SchemaCache) Put(rel *format.Relation) {
	if rel == nil {
		return
	}
	ns := rel.Namespace
	if ns == "" {
		ns = "public"
	}
	c.mu.Lock()
	c.byOID[rel.OID] = rel
	c.byTable[ns+"."+rel.Name] = rel
	c.mu.Unlock()
}

// GetByOID returns the cached relation for a PostgreSQL table OID.
func (c *SchemaCache) GetByOID(oid uint32) (*format.Relation, bool) {
	c.mu.RLock()
	rel, ok := c.byOID[oid]
	c.mu.RUnlock()
	return rel, ok
}

// GetByTable returns the cached relation for schema.table.
func (c *SchemaCache) GetByTable(schema, table string) (*format.Relation, bool) {
	if schema == "" {
		schema = "public"
	}
	c.mu.RLock()
	rel, ok := c.byTable[schema+"."+table]
	c.mu.RUnlock()
	return rel, ok
}

// ReplicaIdentityFull is format.Relation.ReplicaID for REPLICA IDENTITY FULL.
const ReplicaIdentityFull = 'f'

// PrimaryKeys returns the column names flagged as key columns (Flags & 1 == 1)
// in the cached relation for schema.table.
func PrimaryKeys(rel *format.Relation) []string {
	if rel == nil {
		return nil
	}
	var pks []string
	for _, col := range rel.Columns {
		if col.Flags&1 == 1 {
			pks = append(pks, col.Name)
		}
	}
	return pks
}
