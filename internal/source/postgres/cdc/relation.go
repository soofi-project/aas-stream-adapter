package cdc

import "github.com/jackc/pglogrepl"

type RelationColumn struct {
	Name     string
	DataType uint32
}

type Relation struct {
	OID     uint32
	Name    string
	Columns []RelationColumn
}

type RelationCache struct {
	byOID map[uint32]Relation
}

func NewRelationCache() *RelationCache {
	return &RelationCache{byOID: make(map[uint32]Relation)}
}

func (c *RelationCache) Add(rm *pglogrepl.RelationMessage) {
	cols := make([]RelationColumn, len(rm.Columns))
	for i, col := range rm.Columns {
		cols[i] = RelationColumn{Name: col.Name, DataType: col.DataType}
	}
	c.byOID[rm.RelationID] = Relation{
		OID:     rm.RelationID,
		Name:    rm.RelationName,
		Columns: cols,
	}
}

func (c *RelationCache) Get(oid uint32) (Relation, bool) {
	r, ok := c.byOID[oid]
	return r, ok
}

func (c *RelationCache) Name(oid uint32) string {
	if r, ok := c.byOID[oid]; ok {
		return r.Name
	}
	return ""
}
