package submodel

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func strptr(s string) *string { return &s }

// TestOverlayValuePrefersTheCommitsOwnTuple is the fix in one assertion: when
// the commit's WAL tuple carries the column, that value wins over whatever the
// read-back returned. The read happens when the adapter gets to the event and
// can therefore already show a later write's value; the tuple cannot.
func TestOverlayValuePrefersTheCommitsOwnTuple(t *testing.T) {
	cols := map[string][]byte{"value_num": []byte("1000001")}
	// What a re-read would return if the next PATCH already landed.
	queried := strptr("1000002")

	got := overlayValue(cols, "value_num", queried)
	if got == nil || *got != "1000001" {
		t.Errorf("overlayValue = %v, want the commit's own 1000001 — "+
			"taking the read's value is exactly the race being fixed", derefForTest(got))
	}
}

// TestOverlayValueTreatsAbsenceAsNullForFixedSizeColumns: numeric, boolean,
// date, time and timestamptz are never TOASTed, so a column missing from the
// tuple can only be NULL. Keeping the read's value there would resurrect a
// value this commit cleared.
func TestOverlayValueTreatsAbsenceAsNullForFixedSizeColumns(t *testing.T) {
	cols := map[string][]byte{"value_text": []byte("now a string")}

	if got := overlayValue(cols, "value_num", strptr("42")); got != nil {
		t.Errorf("overlayValue(value_num absent) = %q, want nil — "+
			"numeric is never TOASTed, so absence is NULL", *got)
	}
}

// TestOverlayValueKeepsTheReadForToastableColumns: text is varlena, so absence
// means NULL *or* unchanged-and-TOASTed. Those two are indistinguishable in the
// tuple, and dropping the value would corrupt every large unchanged text.
func TestOverlayValueKeepsTheReadForToastableColumns(t *testing.T) {
	cols := map[string][]byte{"value_num": []byte("7")}

	got := overlayValue(cols, "value_text", strptr("a large unchanged value"))
	if got == nil || *got != "a large unchanged value" {
		t.Errorf("overlayValue(value_text absent) = %v, want the read's value kept — "+
			"absence is ambiguous for TOASTable columns", derefForTest(got))
	}
}

// TestOverlayValueWithoutATupleChangesNothing: an element this commit did not
// write must be reconstructed exactly as before. The overlay is additive, never
// a new failure mode for untouched elements.
func TestOverlayValueWithoutATupleChangesNothing(t *testing.T) {
	if got := overlayValue(nil, "value_num", strptr("42")); got == nil || *got != "42" {
		t.Errorf("overlayValue(no tuple) = %v, want the read's value untouched", derefForTest(got))
	}
}

// TestOverlayBoolReadsPgoutputsEncoding. pgoutput renders boolean as "t"/"f",
// not "true"/"false"; reading it as a Go bool literal would make every false
// look true.
func TestOverlayBoolReadsPgoutputsEncoding(t *testing.T) {
	yes := true
	for _, c := range []struct {
		raw  string
		want bool
	}{{"t", true}, {"f", false}, {"true", true}, {"false", false}} {
		got := overlayBool(map[string][]byte{"value_bool": []byte(c.raw)}, "value_bool", &yes)
		if got == nil || *got != c.want {
			t.Errorf("overlayBool(%q) = %v, want %v", c.raw, got, c.want)
		}
	}
}

// TestNewWalOverlayCollectsOnlyOverlayableTables. submodel_element and the
// multi-row detail tables are deliberately not overlaid — see overlayTables —
// and picking them up here would apply a column swap to rows whose values the
// overlay cannot represent.
func TestNewWalOverlayCollectsOnlyOverlayableTables(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		{Type: cdc.Update, Table: "property_element", Columns: map[string][]byte{"id": []byte("5"), "value_num": []byte("1")}},
		{Type: cdc.Update, Table: "range_element", Columns: map[string][]byte{"id": []byte("6"), "min_num": []byte("2")}},
		{Type: cdc.Update, Table: "submodel_element", Columns: map[string][]byte{"id": []byte("7")}},
		{Type: cdc.Update, Table: "multilanguage_property_value", Columns: map[string][]byte{"submodel_element_id": []byte("8")}},
	})

	if overlay.columns("property_element", 5) == nil {
		t.Error("property_element 5 not collected")
	}
	if overlay.columns("range_element", 6) == nil {
		t.Error("range_element 6 not collected")
	}
	if overlay.columns("submodel_element", 7) != nil {
		t.Error("submodel_element collected, but it carries no element value to overlay")
	}
}

// TestNewWalOverlaySkipsDeletes: the row is gone, there is no value to carry,
// and the event for a deleted element carries none either.
func TestNewWalOverlaySkipsDeletes(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		{Type: cdc.Delete, Table: "property_element", Columns: map[string][]byte{"id": []byte("5"), "value_num": []byte("1")}},
	})
	if overlay.columns("property_element", 5) != nil {
		t.Error("a delete was collected into the overlay")
	}
}

// TestNewWalOverlayLastWriteWins: a transaction that wrote the same row twice
// ends at the second value, and that is what the commit leaves behind.
func TestNewWalOverlayLastWriteWins(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		{Type: cdc.Update, Table: "property_element", Columns: map[string][]byte{"id": []byte("5"), "value_num": []byte("1")}},
		{Type: cdc.Update, Table: "property_element", Columns: map[string][]byte{"id": []byte("5"), "value_num": []byte("2")}},
	})
	cols := overlay.columns("property_element", 5)
	if cols == nil || string(cols["value_num"]) != "2" {
		t.Errorf("overlay kept %q, want the transaction's last value 2", cols["value_num"])
	}
}

// TestNilOverlayIsUsable: the whole-submodel and backfill paths pass nil, and a
// nil map must simply miss rather than panic.
func TestNilOverlayIsUsable(t *testing.T) {
	var overlay walOverlay
	if overlay.columns("property_element", 1) != nil {
		t.Error("nil overlay returned columns")
	}
}

func derefForTest(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}
