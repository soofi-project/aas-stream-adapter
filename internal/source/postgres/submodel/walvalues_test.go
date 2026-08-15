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

// TestNewWalOverlayCollectsOnlyOverlayableTables. submodel_element is
// deliberately not overlaid — see overlayTables — and picking it up here would
// apply a column swap to rows whose values the overlay cannot represent. The
// multi-row multilanguage_property_value is collected separately (as a set, not
// a column swap); an MLP change without a wipe is deliberately left unclaimed
// here, exactly as newWalOverlay does.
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

// TestNilOverlayIsUsable: the whole-submodel path passes nil, and a nil map
// must simply miss rather than panic.
func TestNilOverlayIsUsable(t *testing.T) {
	var overlay *walOverlay
	if overlay.columns("property_element", 1) != nil {
		t.Error("nil overlay returned columns")
	}
	if _, ok := overlay.multiLanguageValues(1); ok {
		t.Error("nil overlay claimed a multilanguage value set")
	}
}

// mlpChange builds one multilanguage_property_value tuple.
func mlpChange(ct cdc.ChangeType, elementID, language, text string) cdc.Change {
	cols := map[string][]byte{"submodel_element_id": []byte(elementID)}
	if language != "" {
		cols["language"] = []byte(language)
	}
	if text != "" {
		cols["text"] = []byte(text)
	}
	return cdc.Change{Type: ct, Table: "multilanguage_property_value", Columns: cols}
}

// TestMultiLanguageValuesTakesTheCommitsOwnRows is the fix in one assertion.
// BaSyx Go's MultiLanguagePropertyHandler.UpdateValueOnly wipes the element's
// rows and re-inserts the new set in one transaction, so the wipe marks the set
// as complete and the inserts after it *are* the commit's value. A read-back
// would return whatever a later commit left behind.
func TestMultiLanguageValuesTakesTheCommitsOwnRows(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		mlpChange(cdc.Delete, "8", "de", "alt"),
		mlpChange(cdc.Insert, "8", "de", "neu"),
		mlpChange(cdc.Insert, "8", "en", "new"),
	})

	values, ok := overlay.multiLanguageValues(8)
	if !ok {
		t.Fatal("the commit wiped and re-inserted the element's rows, so its set is complete")
	}
	want := []mlpValue{{language: "de", text: "neu"}, {language: "en", text: "new"}}
	if len(values) != len(want) {
		t.Fatalf("multiLanguageValues = %v, want %v", values, want)
	}
	for i := range want {
		if values[i] != want[i] {
			t.Errorf("value %d = %v, want %v — WAL order is insertion order, "+
				"which is the read-back's ORDER BY id", i, values[i], want[i])
		}
	}
}

// TestMultiLanguageValuesRepresentsAClearedValue: a reset to an empty list is a
// wipe with no inserts following it. That is an established set — an empty one —
// and not "nothing to say"; falling back to the read-back there would resurrect
// values this commit cleared.
func TestMultiLanguageValuesRepresentsAClearedValue(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{mlpChange(cdc.Delete, "8", "de", "alt")})

	values, ok := overlay.multiLanguageValues(8)
	if !ok {
		t.Fatal("a wipe without inserts is an established empty set")
	}
	if len(values) != 0 {
		t.Errorf("multiLanguageValues = %v, want empty", values)
	}
}

// TestMultiLanguageValuesIgnoresRowsBeforeTheLastWipe: a transaction that
// updates the same element twice ends at the second set. Rows from before the
// later wipe are gone by the time the commit lands.
func TestMultiLanguageValuesIgnoresRowsBeforeTheLastWipe(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		mlpChange(cdc.Delete, "8", "de", "erst"),
		mlpChange(cdc.Insert, "8", "de", "zwischen"),
		mlpChange(cdc.Delete, "8", "de", "zwischen"),
		mlpChange(cdc.Insert, "8", "de", "zuletzt"),
	})

	values, ok := overlay.multiLanguageValues(8)
	if !ok {
		t.Fatal("set not established")
	}
	if len(values) != 1 || values[0].text != "zuletzt" {
		t.Errorf("multiLanguageValues = %v, want only the rows after the last wipe", values)
	}
}

// TestMultiLanguageValuesFallsBackWithoutAWipe: inserts alone — element
// creation, or a whole-submodel write — say nothing about the rows the commit
// did not touch. A partial set would be worse than the read-back, so the set is
// not established and the read-back stands.
func TestMultiLanguageValuesFallsBackWithoutAWipe(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{mlpChange(cdc.Insert, "8", "de", "neu")})

	if values, ok := overlay.multiLanguageValues(8); ok {
		t.Errorf("multiLanguageValues = %v, ok — inserts without a wipe cannot be known to be the whole set", values)
	}
}

// TestMultiLanguageValuesFallsBackOnAnIncompleteRow: language and text are
// varlena, so a column missing from a tuple means NULL *or* unchanged-TOAST.
// Either way the row cannot be reproduced, and one unusable row makes the whole
// set unusable — the rule is completeness before use.
func TestMultiLanguageValuesFallsBackOnAnIncompleteRow(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		mlpChange(cdc.Delete, "8", "de", "alt"),
		mlpChange(cdc.Insert, "8", "de", "neu"),
		mlpChange(cdc.Insert, "8", "en", ""), // text absent from the tuple
	})

	if values, ok := overlay.multiLanguageValues(8); ok {
		t.Errorf("multiLanguageValues = %v, ok — a row whose text the tuple does not carry breaks the set", values)
	}
}

// TestMultiLanguageValuesFallsBackOnAnUnattributableWipe: without REPLICA
// IDENTITY FULL a delete tuple carries only the row's own PK, so the wipe cannot
// be attributed to an element. It may well have hit an element whose inserts
// this commit also carries, which would make that element's set look complete
// when it is not — so an unattributable wipe disables the overlay for the whole
// transaction rather than for nothing.
func TestMultiLanguageValuesFallsBackOnAnUnattributableWipe(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		{Type: cdc.Delete, Table: "multilanguage_property_value", Columns: map[string][]byte{"id": []byte("3")}},
		mlpChange(cdc.Delete, "8", "de", "alt"),
		mlpChange(cdc.Insert, "8", "de", "neu"),
	})

	if values, ok := overlay.multiLanguageValues(8); ok {
		t.Errorf("multiLanguageValues = %v, ok — a wipe of unknown ownership makes every set in the commit suspect", values)
	}
}

// TestMultiLanguageValuesIsPerElement: one element's wipe says nothing about
// another's, and the untouched element must still fall back.
func TestMultiLanguageValuesIsPerElement(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		mlpChange(cdc.Delete, "8", "de", "alt"),
		mlpChange(cdc.Insert, "8", "de", "neu"),
	})

	if _, ok := overlay.multiLanguageValues(9); ok {
		t.Error("element 9 was not written by this commit, yet its set was claimed established")
	}
}

func derefForTest(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}
