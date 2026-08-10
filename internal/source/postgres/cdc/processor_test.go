package cdc

import (
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
)

func TestProcessorBeginCommitNoChanges(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	group := p.Process(&pglogrepl.BeginMessage{
		FinalLSN: 0x100,
		Xid:      42,
	})
	if group != nil {
		t.Fatal("Begin should not return a group")
	}

	group = p.Process(&pglogrepl.CommitMessage{
		CommitLSN:         0x200,
		CommitTime:        time.Now(),
		TransactionEndLSN: 0x200,
	})
	if group == nil {
		t.Fatal("Commit should return a group")
	}
	if group.BeginLSN != 0x100 {
		t.Errorf("BeginLSN = %x, want 100", group.BeginLSN)
	}
	if group.CommitLSN != 0x200 {
		t.Errorf("CommitLSN = %x, want 200", group.CommitLSN)
	}
	if len(group.Changes) != 0 {
		t.Errorf("expected 0 changes, got %d", len(group.Changes))
	}
}

func TestProcessorBeginCommitWithInsert(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	// Register relation first.
	p.Process(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Namespace:    "public",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "aas_id", DataType: 1043},
		},
	})

	p.Process(&pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	p.Process(&pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText},
				{Data: []byte("https://example.com/aas/1"), DataType: pglogrepl.TupleDataTypeText},
			},
		},
	})

	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200, CommitTime: time.Now()})
	if group == nil {
		t.Fatal("expected a group after commit")
	}
	if len(group.Changes) != 1 {
		t.Fatalf("expected 1 change, got %d", len(group.Changes))
	}
	ch := group.Changes[0]
	if ch.Table != "aas" {
		t.Errorf("Table = %q, want aas", ch.Table)
	}
	if ch.Type != Insert {
		t.Errorf("Type = %c, want I", ch.Type)
	}
	if string(ch.Columns["aas_id"]) != "https://example.com/aas/1" {
		t.Errorf("aas_id = %q", string(ch.Columns["aas_id"]))
	}
}

func TestProcessorGroupByTable(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	p.Process(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 23}},
	})
	p.Process(&pglogrepl.RelationMessage{
		RelationID:   2,
		RelationName: "aas_payload",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "aas_id", DataType: 23}},
	})

	p.Process(&pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	p.Process(&pglogrepl.InsertMessage{RelationID: 1, Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}}})
	p.Process(&pglogrepl.InsertMessage{RelationID: 2, Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}}})

	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group == nil {
		t.Fatal("expected a group")
	}
	if len(group.Changes) != 2 {
		t.Fatalf("expected 2 changes, got %d", len(group.Changes))
	}
	if !group.Tables["aas"] {
		t.Error("expected Tables[aas]")
	}
	if !group.Tables["aas_payload"] {
		t.Error("expected Tables[aas_payload]")
	}
}

func TestProcessorInsertUpdateSameTxn(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	p.Process(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "submodel_element",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "root_sme_id", DataType: 23},
		},
	})

	p.Process(&pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	// Insert
	p.Process(&pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
				{Data: nil, DataType: pglogrepl.TupleDataTypeNull},
			},
		},
	})
	// Update (set root_sme_id to self)
	p.Process(&pglogrepl.UpdateMessage{
		RelationID: 1,
		NewTuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
			},
		},
	})

	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group == nil {
		t.Fatal("expected a group")
	}
	if len(group.Changes) != 2 {
		t.Fatalf("expected 2 changes, got %d", len(group.Changes))
	}
}

func TestProcessorDeleteWithNullColumn(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	p.Process(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "aas_id", DataType: 1043},
		},
	})

	p.Process(&pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	// Simulate a DELETE with only the PK visible (REPLICA IDENTITY DEFAULT).
	p.Process(&pglogrepl.DeleteMessage{
		RelationID:   1,
		OldTupleType: 'K',
		OldTuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("5"), DataType: pglogrepl.TupleDataTypeText},
				// aas_id is NULL (not present in key-only tuple)
			},
		},
	})

	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group == nil {
		t.Fatal("expected a group")
	}
	if len(group.Changes) != 1 {
		t.Fatalf("expected 1 change, got %d", len(group.Changes))
	}
	ch := group.Changes[0]
	if ch.Type != Delete {
		t.Errorf("expected Delete, got %c", ch.Type)
	}
	if string(ch.Columns["id"]) != "5" {
		t.Errorf("id = %q, want 5", string(ch.Columns["id"]))
	}
	// aas_id should not be present (null column is skipped)
	if _, ok := ch.Columns["aas_id"]; ok {
		t.Error("aas_id should be omitted for null column")
	}
}

func TestProcessorCommitWithoutBegin(t *testing.T) {
	p := NewMessageProcessor(slog.Default())
	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group != nil {
		t.Error("expected nil for commit without begin")
	}
}

func TestProcessorInsertWithoutBegin(t *testing.T) {
	p := NewMessageProcessor(slog.Default())
	_ = p.Process(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 23}},
	})
	// Insert without a preceding Begin should be silently ignored.
	_ = p.Process(&pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple:      &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}},
	})
	if p.Current != nil {
		t.Error("Current should remain nil when no Begin preceded")
	}
}

func TestProcessorUnknownRelation(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	p.Process(&pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	// Insert for a relation that was never declared.
	p.Process(&pglogrepl.InsertMessage{
		RelationID: 999,
		Tuple:      &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("x"), DataType: pglogrepl.TupleDataTypeText}}},
	})

	group := p.Process(&pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group == nil {
		t.Fatal("expected a group")
	}
	if len(group.Changes) != 0 {
		t.Errorf("expected 0 changes (unknown relation skipped), got %d", len(group.Changes))
	}
}
