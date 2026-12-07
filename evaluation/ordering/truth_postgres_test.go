package ordering

import (
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
)

// Relation ids and column sets of the synthetic stream. Only the columns the
// reader looks at, in an order other than the reader's own lookups, so a reader
// that assumed column positions would fail here.
const (
	relElement  uint32 = 1
	relProperty uint32 = 2
)

var (
	elementColumns  = []string{"idshort_path", "id", "submodel_id"}
	propertyColumns = []string{"value_num", "id", "value_text"}
)

// truthHarness feeds synthetic pgoutput messages through PostgresTruth.handle,
// the decode step the integration tests can only reach through a live WAL.
type truthHarness struct {
	t         *testing.T
	truth     *PostgresTruth
	relations map[uint32]string
	columns   map[uint32][]string
}

// newTruthHarness builds a reader the way NewPostgresTruth would after its
// startup queries: surrogates resolved, the path map seeded. recordInserts off
// is the default reader.
func newTruthHarness(t *testing.T, recordInserts bool, surrogates []int64, seed map[int64]string) *truthHarness {
	t.Helper()
	h := &truthHarness{
		t: t,
		truth: &PostgresTruth{
			submodelSurrogates: surrogateSet(surrogates),
			probeLeaf:          lastPathSegment(PCNElementPath),
			recordInserts:      recordInserts,
			containerPath:      PCNRecordsIDShort,
			recordLeaf:         PCNProbeIDShort,
			paths:              seed,
		},
		relations: map[uint32]string{},
		columns:   map[uint32][]string{},
	}
	h.send(relation(relElement, truthIdentityTable, elementColumns))
	h.send(relation(relProperty, truthValueTable, propertyColumns))
	return h
}

func (h *truthHarness) send(msg pglogrepl.Message) {
	h.truth.handle(msg, time.Time{}, h.relations, h.columns)
}

func (h *truthHarness) sendAt(msg pglogrepl.Message, at time.Time) {
	h.truth.handle(msg, at, h.relations, h.columns)
}

func relation(id uint32, name string, cols []string) *pglogrepl.RelationMessage {
	m := &pglogrepl.RelationMessage{RelationID: id, RelationName: name}
	for _, c := range cols {
		m.Columns = append(m.Columns, &pglogrepl.RelationMessageColumn{Name: c})
	}
	return m
}

// tuple renders values in the column order of cols; a missing key is NULL.
func tuple(cols []string, values map[string]string) *pglogrepl.TupleData {
	td := &pglogrepl.TupleData{}
	for _, c := range cols {
		v, ok := values[c]
		if !ok {
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull})
			continue
		}
		td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{
			DataType: pglogrepl.TupleDataTypeText, Length: uint32(len(v)), Data: []byte(v)})
	}
	return td
}

func insertElement(id, submodel int64, path string) *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: relElement, Tuple: tuple(elementColumns, map[string]string{
		"id": strconv.FormatInt(id, 10), "submodel_id": strconv.FormatInt(submodel, 10), "idshort_path": path})}
}

func insertProperty(id int64, value string) *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: relProperty, Tuple: tuple(propertyColumns, map[string]string{
		"id": strconv.FormatInt(id, 10), "value_text": value})}
}

func updateProperty(id int64, value string) *pglogrepl.UpdateMessage {
	return &pglogrepl.UpdateMessage{RelationID: relProperty, NewTuple: tuple(propertyColumns, map[string]string{
		"id": strconv.FormatInt(id, 10), "value_text": value})}
}

// postRecord is the transaction a record POST commits on BaSyx Go: the
// record's and its property's base rows first, then the property's value row.
func (h *truthHarness) postRecord(submodel, recordID, propID int64, value string, at time.Time) {
	h.send(insertElement(recordID, submodel, PCNRecordsIDShort+".R"+value))
	h.send(insertElement(propID, submodel, PCNRecordsIDShort+".R"+value+"."+PCNProbeIDShort))
	h.sendAt(insertProperty(propID, value), at)
}

func TestPostgresTruth_RecordInsertCapturedWithCommitTimeAndID(t *testing.T) {
	h := newTruthHarness(t, true, []int64{7, 8}, map[int64]string{100: PCNRecordsIDShort})
	commit := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	lsn := pglogrepl.LSN(0x16B3F28)
	at := commit.Add(3 * time.Millisecond)

	h.send(&pglogrepl.BeginMessage{FinalLSN: lsn, CommitTime: commit})
	h.postRecord(8, 101, 102, "1000001", at)

	got := h.truth.Entries()
	if len(got) != 1 {
		t.Fatalf("entries = %d, want 1: %+v", len(got), got)
	}
	e := got[0]
	if e.Value != 1000001 {
		t.Errorf("value = %d, want 1000001", e.Value)
	}
	if !e.At.Equal(at) {
		t.Errorf("At = %v, want the WAL receipt time %v", e.At, at)
	}
	if !e.DBTime.Equal(commit) {
		t.Errorf("DBTime = %v, want the BEGIN's commit time %v", e.DBTime, commit)
	}
	if e.CommitID != commitIDFromLSN(lsn) {
		t.Errorf("CommitID = %q, want %q", e.CommitID, commitIDFromLSN(lsn))
	}
	if want := "Records.R1000001.ManufacturerChangeID"; e.Path != want {
		t.Errorf("Path = %q, want %q", e.Path, want)
	}
}

// Flag off is today's reader: a property_element INSERT is a PUT replace's
// re-insert of an old value and must not enter the sequence.
func TestPostgresTruth_RecordInsertIgnoredWhenFlagOff(t *testing.T) {
	h := newTruthHarness(t, false, []int64{7}, map[int64]string{100: PCNRecordsIDShort})
	h.send(&pglogrepl.BeginMessage{FinalLSN: 1, CommitTime: time.Unix(1, 0)})
	h.postRecord(7, 101, 102, "1000001", time.Unix(2, 0))

	if got := h.truth.Entries(); len(got) != 0 {
		t.Fatalf("flag off recorded %d INSERT entries, want 0: %+v", len(got), got)
	}
	// The identity rows are still tracked, as before.
	if _, ok := h.truth.paths[102]; !ok {
		t.Error("flag off stopped tracking submodel_element INSERTs")
	}
}

func TestPostgresTruth_RecordInsertIgnoredForAnotherSubmodel(t *testing.T) {
	h := newTruthHarness(t, true, []int64{7}, map[int64]string{100: PCNRecordsIDShort})
	h.send(&pglogrepl.BeginMessage{FinalLSN: 1, CommitTime: time.Unix(1, 0)})
	h.postRecord(9, 201, 202, "1000001", time.Unix(2, 0))

	if got := h.truth.Entries(); len(got) != 0 {
		t.Fatalf("recorded %d entries from a submodel outside the set, want 0: %+v", len(got), got)
	}
}

// Only Records.<record>.ManufacturerChangeID is a record's identity: another
// property of the record, a same-named property outside the container and one
// nested deeper inside a record are not.
func TestPostgresTruth_RecordInsertIgnoredForNonLeafProperty(t *testing.T) {
	h := newTruthHarness(t, true, []int64{7}, map[int64]string{100: PCNRecordsIDShort})
	h.send(&pglogrepl.BeginMessage{FinalLSN: 1, CommitTime: time.Unix(1, 0)})
	for id, path := range map[int64]string{
		301: "Records.R5.DateOfRecord",
		302: "ManufacturerChangeID",
		303: "Other.R5.ManufacturerChangeID",
		304: "Records.R5.Inner.ManufacturerChangeID",
		305: "Records.ManufacturerChangeID",
	} {
		h.send(insertElement(id, 7, path))
		h.send(insertProperty(id, "5"))
	}
	if got := h.truth.Entries(); len(got) != 0 {
		t.Fatalf("recorded %d entries for non-record-leaf properties, want 0: %+v", len(got), got)
	}
}

// The UPDATE path is untouched by the flag: a $value PATCH of the probe is
// recorded with either setting.
func TestPostgresTruth_UpdateStillCaptured(t *testing.T) {
	for _, flag := range []bool{false, true} {
		h := newTruthHarness(t, flag, []int64{7}, map[int64]string{
			100: PCNRecordsIDShort, 102: "Records.R1.ManufacturerChangeID"})
		commit := time.Unix(10, 0)
		h.send(&pglogrepl.BeginMessage{FinalLSN: 0xABC, CommitTime: commit})
		h.sendAt(updateProperty(102, "42"), time.Unix(11, 0))

		got := h.truth.Entries()
		if len(got) != 1 {
			t.Fatalf("flag=%v: entries = %d, want 1", flag, len(got))
		}
		if got[0].Value != 42 || !got[0].DBTime.Equal(commit) || got[0].CommitID != "ABC" {
			t.Errorf("flag=%v: entry = %+v, want value 42, DBTime %v, CommitID ABC", flag, got[0], commit)
		}
	}
}

func updateElement(id, submodel int64, path string) *pglogrepl.UpdateMessage {
	return &pglogrepl.UpdateMessage{RelationID: relElement, NewTuple: tuple(elementColumns, map[string]string{
		"id": strconv.FormatInt(id, 10), "submodel_id": strconv.FormatInt(submodel, 10), "idshort_path": path})}
}

// renameHarness seeds a collection (id 10) holding the probe (id 11) under
// "Nest", the shape the rename workload prepares.
func renameHarness(t *testing.T) (*truthHarness, string, string) {
	t.Helper()
	leaf := lastPathSegment(PCNElementPath)
	before, after := "Nest."+leaf, "Renamed."+leaf
	h := newTruthHarness(t, false, []int64{7}, map[int64]string{10: "Nest", 11: before})
	return h, before, after
}

// The rename workload's PUT on BaSyx Go 1.1.5+ rewrites idshort_path of the
// collection and its descendants and leaves the probe's value row alone. A
// log-driven publisher delivers that commit with the probe's unchanged value
// under the new path, and the MongoDB reader records the same commit from its
// post-image, so the PostgreSQL reader must record it too.
func TestPostgresTruth_RenameWithoutValueWriteRecordsTheCarriedValue(t *testing.T) {
	h, before, after := renameHarness(t)
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x100})
	h.send(updateProperty(11, "1000051"))
	h.send(&pglogrepl.CommitMessage{})

	commit := time.Date(2026, 12, 7, 17, 0, 0, 0, time.UTC)
	at := commit.Add(2 * time.Millisecond)
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x200, CommitTime: commit})
	h.sendAt(updateElement(10, 7, "Renamed"), at)
	h.sendAt(updateElement(11, 7, after), at)
	h.send(&pglogrepl.CommitMessage{})

	got := h.truth.Entries()
	if len(got) != 2 {
		t.Fatalf("entries = %d, want 2 (the PATCH and the rename commit): %+v", len(got), got)
	}
	if got[0].Value != 1000051 || got[0].Path != before {
		t.Errorf("PATCH entry = %+v, want 1000051 under %q", got[0], before)
	}
	r := got[1]
	if r.Value != 1000051 || r.Path != after {
		t.Errorf("rename entry = %+v, want the carried value 1000051 under %q", r, after)
	}
	if r.CommitID != commitIDFromLSN(0x200) || !r.DBTime.Equal(commit) || !r.At.Equal(at) {
		t.Errorf("rename entry dated %q %v %v, want the rename transaction's %q %v %v",
			r.CommitID, r.DBTime, r.At, commitIDFromLSN(0x200), commit, at)
	}
}

// A transaction that moves the probe and also writes its value is one commit
// with one value: only the value write is recorded.
func TestPostgresTruth_RenameWithValueWriteRecordsOneEntry(t *testing.T) {
	h, _, after := renameHarness(t)
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x100})
	h.send(updateProperty(11, "5"))
	h.send(&pglogrepl.CommitMessage{})
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x200})
	h.send(updateElement(11, 7, after))
	h.send(updateProperty(11, "6"))
	h.send(&pglogrepl.CommitMessage{})

	got := h.truth.Entries()
	if len(got) != 2 || got[1].Value != 6 || got[1].Path != after {
		t.Fatalf("entries = %+v, want the PATCH 5 and one entry 6 under %q", got, after)
	}
}

// A probe moved before any value of the run was recorded has no known value,
// and the log does not say what it held, so nothing is recorded.
func TestPostgresTruth_RenameBeforeAnyValueRecordsNothing(t *testing.T) {
	h, _, after := renameHarness(t)
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x200})
	h.send(updateElement(11, 7, after))
	h.send(&pglogrepl.CommitMessage{})
	if got := h.truth.Entries(); len(got) != 0 {
		t.Fatalf("entries = %+v, want none", got)
	}
}

// An identity UPDATE that leaves the probe's path as it was is not a move, and
// moving a sibling is not a move of the probe.
func TestPostgresTruth_UnchangedPathOrOtherElementRecordsNothing(t *testing.T) {
	h, before, _ := renameHarness(t)
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x100})
	h.send(updateProperty(11, "5"))
	h.send(&pglogrepl.CommitMessage{})
	h.send(&pglogrepl.BeginMessage{FinalLSN: 0x200})
	h.send(updateElement(11, 7, before))
	h.send(updateElement(10, 7, "Renamed"))
	h.send(&pglogrepl.CommitMessage{})
	if got := h.truth.Entries(); len(got) != 1 {
		t.Fatalf("entries = %+v, want only the PATCH", got)
	}
}
