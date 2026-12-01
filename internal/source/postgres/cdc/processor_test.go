package cdc

import (
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
)

func TestProcessorBeginCommitNoChanges(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	group := process(t, p, &pglogrepl.BeginMessage{
		FinalLSN: 0x100,
		Xid:      42,
	})
	if group != nil {
		t.Fatal("Begin should not return a group")
	}

	group = process(t, p, &pglogrepl.CommitMessage{
		CommitLSN:         0x200,
		CommitTime:        time.Now(),
		TransactionEndLSN: 0x200,
	})
	if group == nil {
		t.Fatal("Commit should return a group")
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
	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Namespace:    "public",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "aas_id", DataType: 1043},
		},
	})

	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	process(t, p, &pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText},
				{Data: []byte("https://example.com/aas/1"), DataType: pglogrepl.TupleDataTypeText},
			},
		},
	})

	group := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x200, CommitTime: time.Now()})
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

	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 23}},
	})
	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   2,
		RelationName: "aas_payload",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "aas_id", DataType: 23}},
	})

	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	process(t, p, &pglogrepl.InsertMessage{RelationID: 1, Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}}})
	process(t, p, &pglogrepl.InsertMessage{RelationID: 2, Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}}})

	group := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x200})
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

	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "submodel_element",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "root_sme_id", DataType: 23},
		},
	})

	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	// Insert
	process(t, p, &pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
				{Data: nil, DataType: pglogrepl.TupleDataTypeNull},
			},
		},
	})
	// Update (set root_sme_id to self)
	process(t, p, &pglogrepl.UpdateMessage{
		RelationID: 1,
		NewTuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
				{Data: []byte("10"), DataType: pglogrepl.TupleDataTypeText},
			},
		},
	})

	group := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group == nil {
		t.Fatal("expected a group")
	}
	if len(group.Changes) != 2 {
		t.Fatalf("expected 2 changes, got %d", len(group.Changes))
	}
}

func TestProcessorDeleteWithNullColumn(t *testing.T) {
	p := NewMessageProcessor(slog.Default())

	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: 23},
			{Name: "aas_id", DataType: 1043},
		},
	})

	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	// Simulate a DELETE with only the PK visible (REPLICA IDENTITY DEFAULT).
	process(t, p, &pglogrepl.DeleteMessage{
		RelationID:   1,
		OldTupleType: 'K',
		OldTuple: &pglogrepl.TupleData{
			Columns: []*pglogrepl.TupleDataColumn{
				{Data: []byte("5"), DataType: pglogrepl.TupleDataTypeText},
				// aas_id is NULL (not present in key-only tuple)
			},
		},
	})

	group := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x200})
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
	group := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x200})
	if group != nil {
		t.Error("expected nil for commit without begin")
	}
}

func TestProcessorInsertWithoutBegin(t *testing.T) {
	p := NewMessageProcessor(slog.Default())
	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: "aas",
		Columns:      []*pglogrepl.RelationMessageColumn{{Name: "id", DataType: 23}},
	})
	// Insert without a preceding Begin should be silently ignored.
	process(t, p, &pglogrepl.InsertMessage{
		RelationID: 1,
		Tuple:      &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText}}},
	})
	if p.Current != nil {
		t.Error("Current should remain nil when no Begin preceded")
	}
}

// A change on a relation the stream never described must stop the stream:
// skipping it would let the commit reach the replica without that row.
func TestProcessorUnknownRelation(t *testing.T) {
	cases := []struct {
		name string
		msg  pglogrepl.Message
	}{
		{"insert", &pglogrepl.InsertMessage{RelationID: 999,
			Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("x"), DataType: pglogrepl.TupleDataTypeText}}}}},
		{"update", &pglogrepl.UpdateMessage{RelationID: 999,
			NewTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("x"), DataType: pglogrepl.TupleDataTypeText}}}}},
		{"delete", &pglogrepl.DeleteMessage{RelationID: 999,
			OldTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{Data: []byte("x"), DataType: pglogrepl.TupleDataTypeText}}}}},
		{"truncate", &pglogrepl.TruncateMessage{RelationNum: 1, RelationIDs: []uint32{999}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := NewMessageProcessor(slog.Default())
			process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
			if _, err := p.Process(c.msg); err == nil {
				t.Fatal("a change on an unknown relation was accepted; it must stop the stream")
			}
		})
	}
}

// A tuple with more columns than its relation message describes must stop
// the stream instead of losing the surplus columns.
func TestProcessorTupleWiderThanRelation(t *testing.T) {
	p := NewMessageProcessor(slog.Default())
	process(t, p, &pglogrepl.RelationMessage{RelationID: 1, RelationName: "t", ColumnNum: 1,
		Columns: []*pglogrepl.RelationMessageColumn{{Name: "id"}}})
	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x100, Xid: 1})
	_, err := p.Process(&pglogrepl.InsertMessage{RelationID: 1, Tuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{Data: []byte("1"), DataType: pglogrepl.TupleDataTypeText},
		{Data: []byte("2"), DataType: pglogrepl.TupleDataTypeText},
	}}})
	if err == nil {
		t.Fatal("a tuple wider than its relation was accepted; the surplus column would be lost")
	}
}

// process is Process for messages that must not fail.
func process(t *testing.T, p *MessageProcessor, msg pglogrepl.Message) *TxGroup {
	t.Helper()
	g, err := p.Process(msg)
	if err != nil {
		t.Fatalf("Process(%T): %v", msg, err)
	}
	return g
}

// The replica's apply needs NULL, unchanged TOAST and a value apart, and the
// old tuple of an UPDATE whose key may have changed.
func TestProcessorColumnStatesAndOldTuple(t *testing.T) {
	p := NewMessageProcessor(slog.Default())
	process(t, p, &pglogrepl.RelationMessage{
		RelationID:   7,
		RelationName: "property_element",
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id"}, {Name: "value_text"}, {Name: "value_num"},
		},
	})
	process(t, p, &pglogrepl.BeginMessage{FinalLSN: 0x10, Xid: 1})
	process(t, p, &pglogrepl.UpdateMessage{
		RelationID:   7,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("1")},
			{DataType: pglogrepl.TupleDataTypeNull},
			{DataType: pglogrepl.TupleDataTypeNull},
		}},
		NewTuple: &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
			{DataType: pglogrepl.TupleDataTypeText, Data: []byte("2")},
			{DataType: pglogrepl.TupleDataTypeToast},
			{DataType: pglogrepl.TupleDataTypeNull},
		}},
	})
	process(t, p, &pglogrepl.TruncateMessage{RelationNum: 1, RelationIDs: []uint32{7}})
	g := process(t, p, &pglogrepl.CommitMessage{CommitLSN: 0x20})
	if g == nil || len(g.Changes) != 2 {
		t.Fatalf("group = %+v, want 2 changes", g)
	}

	up := g.Changes[0]
	want := map[string]ColumnState{"id": ColumnValue, "value_text": ColumnUnchanged, "value_num": ColumnNull}
	for col, st := range want {
		if up.States[col] != st {
			t.Errorf("state of %s = %d, want %d", col, up.States[col], st)
		}
	}
	if _, ok := up.Columns["value_text"]; ok {
		t.Error("an unchanged TOAST column must not appear in Columns")
	}
	if string(up.Columns["id"]) != "2" || string(up.OldColumns["id"]) != "1" {
		t.Errorf("id new %q old %q, want 2 and 1", up.Columns["id"], up.OldColumns["id"])
	}

	if tr := g.Changes[1]; tr.Type != Truncate || tr.Table != "property_element" {
		t.Errorf("truncate change = %+v", tr)
	}
}
