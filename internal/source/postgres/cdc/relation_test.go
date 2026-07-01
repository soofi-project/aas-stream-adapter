package cdc

import (
	"testing"

	"github.com/jackc/pglogrepl"
)

func TestRelationCacheAddAndGet(t *testing.T) {
	c := NewRelationCache()
	rm := pglogrepl.RelationMessage{
		RelationID:   42,
		RelationName: "aas",
		Namespace:    "public",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "aas_id", DataType: 1043},
			{Name: "id_short", DataType: 1043},
		},
	}
	c.Add(&rm)

	rel, ok := c.Get(42)
	if !ok {
		t.Fatal("expected to find relation 42")
	}
	if rel.Name != "aas" {
		t.Errorf("name = %q, want aas", rel.Name)
	}
	if len(rel.Columns) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(rel.Columns))
	}
	if rel.Columns[1].Name != "aas_id" {
		t.Errorf("column[1].Name = %q, want aas_id", rel.Columns[1].Name)
	}
}

func TestRelationCacheGetUnknown(t *testing.T) {
	c := NewRelationCache()
	_, ok := c.Get(999)
	if ok {
		t.Error("expected false for unknown OID")
	}
}

func TestRelationCacheOverwrite(t *testing.T) {
	c := NewRelationCache()
	c.Add(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "old",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "x", DataType: 23}},
	})
	c.Add(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "new",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "y", DataType: 1043}},
	})
	rel, ok := c.Get(1)
	if !ok {
		t.Fatal("expected to find relation 1")
	}
	if rel.Name != "new" {
		t.Errorf("name = %q, want new (should overwrite)", rel.Name)
	}
	if len(rel.Columns) != 1 || rel.Columns[0].Name != "y" {
		t.Errorf("columns should be replaced, got %+v", rel.Columns)
	}
}

func TestRelationCacheName(t *testing.T) {
	c := NewRelationCache()
	c.Add(&pglogrepl.RelationMessage{
		RelationID:   5,
		RelationName: "submodel",
	})
	if name := c.Name(5); name != "submodel" {
		t.Errorf("Name(5) = %q, want submodel", name)
	}
	if name := c.Name(999); name != "" {
		t.Errorf("Name(999) = %q, want empty", name)
	}
}
