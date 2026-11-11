package ordering

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The address comparison's tests, kept together because they are one story: a
// harness that scores a right value at a wrong address as clean cannot see the
// defect class it was extended for.

// idtaAddressedEvent is the adapter's differential payload with its
// observableReference — the shape whose element keys, one per level, spell out
// the address the adapter resolved the change to, and therefore the address
// that can be wrong.
func idtaAddressedEvent(addressedAs string, value int64) []byte {
	keys := `{"type":"Submodel","value":"urn:sm:probe"}`
	segments := strings.Split(addressedAs, ".")
	for i, seg := range segments {
		typ := "SubmodelElementCollection"
		if i == len(segments)-1 {
			typ = "Property"
		}
		keys += fmt.Sprintf(`,{"type":%q,"value":%q}`, typ, seg)
	}
	return []byte(fmt.Sprintf(`{
		"observableReference":{"type":"ModelReference","keys":[%s]},
		"payload":{"idShort":%q,"modelType":"Property","value":"%d"}}`,
		keys, lastPathSegment(addressedAs), value))
}

// idtaWholeSubmodelEvent is the fallback shape: no per-element claim, the whole
// submodel, the probe nested one level down inside a collection. It is the only
// shape the degraded MongoDB configuration produces, so an extractor that
// cannot descend into it cannot measure that configuration at all.
func idtaWholeSubmodelEvent(collection string, value int64) []byte {
	return []byte(fmt.Sprintf(`{
		"observableReference":{"type":"ModelReference","keys":[
			{"type":"Submodel","value":"urn:sm:probe"}]},
		"payload":{"idShort":"ProbeSubmodel","submodelElements":[
			{"idShort":"Unrelated","modelType":"Property","value":"1"},
			{"idShort":%q,"modelType":"SubmodelElementCollection","value":[
				{"idShort":"OrderingProbe","modelType":"Property","value":"%d"}]}]}}`,
		collection, value))
}

// idtaCollectionRootedEvent is the shape both adapters emit for a change inside
// a collection: the payload is the collection itself — idShort is the
// collection's name, value is its children array — and the observableReference
// names only that root, the level the source indexed the change by, not the
// probe's full path. It is the shape the rename workload's commits arrive in, so an
// extractor that does not descend into it scores the whole arm as silent.
func idtaCollectionRootedEvent(collection string, value int64) []byte {
	return []byte(fmt.Sprintf(`{
		"observableReference":{"type":"ModelReference","keys":[
			{"type":"Submodel","value":"urn:sm:probe"},
			{"type":"SubmodelElementCollection","value":%q}]},
		"payload":{"idShort":%q,"modelType":"SubmodelElementCollection","value":[
			{"idShort":"OrderingProbe","modelType":"Property","value":"%d"}]}}`,
		collection, collection, value))
}

func TestExtractProbe_IDTADifferentialReportsTheEventsOwnAddress(t *testing.T) {
	probe, ok, err := ExtractProbe(SchemaIDTA, "Nest.OrderingProbe",
		idtaAddressedEvent("Renamed.OrderingProbe", 7))

	if err != nil {
		t.Fatalf("ExtractProbe: %v", err)
	}
	if !ok {
		t.Fatal("an event for the probe under a renamed ancestor was not recognised as the probe — " +
			"a post-rename event must be scored as misaddressed, not dropped from the sample")
	}
	if probe.Value != 7 {
		t.Errorf("value = %d, want 7", probe.Value)
	}
	if !probe.PathKnown || probe.Path != "Renamed.OrderingProbe" {
		t.Errorf("path = (%q, known=%v), want (\"Renamed.OrderingProbe\", true)", probe.Path, probe.PathKnown)
	}
}

// The whole-entity fallback has no per-element address, so the path has to be
// composed from where the element sits in the document. The probe sits inside a
// collection on purpose: a top-level-only scan finds nothing here and reports an
// empty sample where the defect should be.
func TestExtractProbe_IDTAWholeSubmodelComposesTheNestedPath(t *testing.T) {
	probe, ok, err := ExtractProbe(SchemaIDTA, "Nest.OrderingProbe",
		idtaWholeSubmodelEvent("Renamed", 9))

	if err != nil {
		t.Fatalf("ExtractProbe: %v", err)
	}
	if !ok {
		t.Fatal("the probe was not found below a collection — the whole-entity arm cannot be scored at all")
	}
	if probe.Value != 9 {
		t.Errorf("value = %d, want 9", probe.Value)
	}
	if !probe.PathKnown || probe.Path != "Renamed.OrderingProbe" {
		t.Errorf("path = (%q, known=%v), want (\"Renamed.OrderingProbe\", true)", probe.Path, probe.PathKnown)
	}
}

// The collection-rooted shape has no per-element address either, but it does
// carry the collection's name in both the payload idShort and the
// observableReference's trailing key, so the path is composed from where the
// probe sits inside the collection. The collection name *as delivered* is what
// a rename changes, which is why this is the shape the rename workload
// produces and must extract.
func TestExtractProbe_IDTACollectionRootedComposesTheNestedPath(t *testing.T) {
	probe, ok, err := ExtractProbe(SchemaIDTA, "OrderingNest.OrderingProbe",
		idtaCollectionRootedEvent("OrderingNest", 11))

	if err != nil {
		t.Fatalf("ExtractProbe: %v", err)
	}
	if !ok {
		t.Fatal("the probe inside a collection-rooted payload was not recognised — the adapter's " +
			"nested-change shape is skipped and the arm reports an empty sample")
	}
	if probe.Value != 11 {
		t.Errorf("value = %d, want 11", probe.Value)
	}
	if !probe.PathKnown || probe.Path != "OrderingNest.OrderingProbe" {
		t.Errorf("path = (%q, known=%v), want (\"OrderingNest.OrderingProbe\", true)",
			probe.Path, probe.PathKnown)
	}
}

// BaSyx over MQTT publishes the bare element; the address is in the topic the
// recorder does not carry down. That must surface as "no address", never as an
// address, or the one arm blind to misaddressing would report the fewest.
func TestExtractProbe_BasyxMQTTReportsNoAddress(t *testing.T) {
	probe, ok, err := ExtractProbe(SchemaBasyxMQTT, "Nest.OrderingProbe",
		[]byte(`{"idShort":"OrderingProbe","modelType":"Property","value":"4"}`))

	if err != nil {
		t.Fatalf("ExtractProbe: %v", err)
	}
	if !ok {
		t.Fatal("the bare element was not recognised as the probe")
	}
	if probe.Value != 4 {
		t.Errorf("value = %d, want 4", probe.Value)
	}
	if probe.PathKnown {
		t.Errorf("PathKnown = true (path %q) — this format carries no address, "+
			"and claiming one would score an unmeasurable arm as clean", probe.Path)
	}
}

func TestExtractProbe_BasyxKafkaReportsTheEnvelopePath(t *testing.T) {
	probe, ok, err := ExtractProbe(SchemaBasyx, "Nest.OrderingProbe",
		[]byte(`{"smElementPath":"Renamed.OrderingProbe","smElement":{"idShort":"OrderingProbe","value":"5"}}`))

	if err != nil {
		t.Fatalf("ExtractProbe: %v", err)
	}
	if !ok {
		t.Fatal("a post-rename BaSyx event was not recognised as the probe")
	}
	if !probe.PathKnown || probe.Path != "Renamed.OrderingProbe" {
		t.Errorf("path = (%q, known=%v), want (\"Renamed.OrderingProbe\", true)", probe.Path, probe.PathKnown)
	}
}

// The measurement this whole change exists for: the value is right, the timing
// is right, and the address is the one a later rename installed rather than the
// one the commit wrote under.
func TestMeasureLatency_RightValueAtTheWrongAddressIsADefect(t *testing.T) {
	truth := []TruthEntry{
		{Value: 1, At: base, Path: "Nest.OrderingProbe"},
		{Value: 2, At: base.Add(10 * time.Millisecond), Path: "Nest.OrderingProbe"},
	}
	messages := []RecordedMessage{
		// Value 1 committed before the rename but published after it, so it
		// carries the new address — the live-query answer, not the commit's.
		{Data: idtaAddressedEvent("Renamed.OrderingProbe", 1), At: base.Add(20 * time.Millisecond)},
		{Data: idtaAddressedEvent("Nest.OrderingProbe", 2), At: base.Add(30 * time.Millisecond)},
	}

	lat, addr, err := MeasureLatency(truth, SchemaIDTA, "Nest.OrderingProbe", messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if addr.Misaddressed != 1 {
		t.Errorf("misaddressed = %d, want 1 — the harness cannot see the defect it was extended for",
			addr.Misaddressed)
	}
	if addr.Checked != 2 {
		t.Errorf("checked = %d, want 2", addr.Checked)
	}
	if addr.Unverifiable != 0 {
		t.Errorf("unverifiable = %d, want 0", addr.Unverifiable)
	}
	// Still delivered, still timed: dropping the sample would remove the events
	// of the suspect configuration from its own latency figures.
	if lat.Samples != 2 {
		t.Errorf("samples = %d, want 2 — a misaddressed event still arrived and must still be timed",
			lat.Samples)
	}
}

func TestMeasureLatency_UnaddressedFormatIsUnverifiableNotClean(t *testing.T) {
	truth := []TruthEntry{{Value: 1, At: base, Path: "Nest.OrderingProbe"}}
	messages := []RecordedMessage{{
		Data: []byte(`{"idShort":"OrderingProbe","modelType":"Property","value":"1"}`),
		At:   base.Add(5 * time.Millisecond),
	}}

	_, addr, err := MeasureLatency(truth, SchemaBasyxMQTT, "Nest.OrderingProbe", messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if addr.Checked != 0 || addr.Misaddressed != 0 {
		t.Errorf("checked=%d misaddressed=%d, want 0/0 — nothing was comparable", addr.Checked, addr.Misaddressed)
	}
	if addr.Unverifiable != 1 {
		t.Errorf("unverifiable = %d, want 1", addr.Unverifiable)
	}
}

// The adapter addresses a change inside a collection by the root element it
// indexes, the ground truth dates the full dotted path. Comparing at root
// granularity is what keeps the two sides comparable: a root claim that matches
// the commit's root is the correct delivery, not a misaddressing.
func TestMeasureLatency_RootClaimMatchingTheCommitRootIsClean(t *testing.T) {
	truth := []TruthEntry{{Value: 1, At: base, Path: "OrderingNest.OrderingProbe"}}
	messages := []RecordedMessage{
		{Data: idtaCollectionRootedEvent("OrderingNest", 1), At: base.Add(5 * time.Millisecond)},
	}

	_, addr, err := MeasureLatency(truth, SchemaIDTA, "OrderingNest.OrderingProbe", messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if addr.Misaddressed != 0 {
		t.Errorf("misaddressed = %d, want 0 — a root claim equal to the commit's root is not a defect",
			addr.Misaddressed)
	}
	if addr.Checked != 1 {
		t.Errorf("checked = %d, want 1", addr.Checked)
	}
	if addr.Unverifiable != 0 {
		t.Errorf("unverifiable = %d, want 0", addr.Unverifiable)
	}
}

// The same comparison must still catch the defect it exists for: a collection
// renamed after the commit is a root mismatch, however the leaves agree.
func TestMeasureLatency_RootGranularityStillCatchesARenamedCollection(t *testing.T) {
	truth := []TruthEntry{{Value: 1, At: base, Path: "OrderingNest.OrderingProbe"}}
	messages := []RecordedMessage{
		{Data: idtaCollectionRootedEvent("OrderingNestRenamed", 1), At: base.Add(5 * time.Millisecond)},
	}

	_, addr, err := MeasureLatency(truth, SchemaIDTA, "OrderingNest.OrderingProbe", messages)
	if err != nil {
		t.Fatalf("MeasureLatency: %v", err)
	}
	if addr.Misaddressed != 1 {
		t.Errorf("misaddressed = %d, want 1 — a collection renamed against the commit's root is the defect under test",
			addr.Misaddressed)
	}
	if addr.Checked != 1 {
		t.Errorf("checked = %d, want 1", addr.Checked)
	}
}

// A same-leaf candidate from a *different depth* must not be taken for the
// probe: the trailing idShort alone is not the identity, or events for a
// deeper nesting the harness never produced would be scored as this element.
func TestMatchesProbe_LeafMatchIsScopedToPathDepth(t *testing.T) {
	if !matchesProbe("Renamed.OrderingProbe", "Nest.OrderingProbe") {
		t.Error("same-depth same-leaf candidate did not match — a renamed ancestor is the measurement")
	}
	if !matchesProbe("OrderingProbe", "OrderingProbe") {
		t.Error("exact match failed")
	}
	if matchesProbe("Deep.Nest.OrderingProbe", "OrderingProbe") {
		t.Error("a deeper candidate matched on the leaf alone — a latent false positive")
	}
	if matchesProbe("Other", "OrderingProbe") {
		t.Error("an unrelated single-segment candidate matched")
	}
}

// The gate is what stops a defective run being read as a result, so the new
// class has to reach it. A Defects that counts a misaddressing but calls itself
// clean would let the sweep proceed on exactly the configuration under test.
func TestDefectsClean_CountsMisaddressing(t *testing.T) {
	if (Defects{Misaddressed: 1, AddressChecked: 10}).Clean() {
		t.Error("Defects.Clean() ignored a misaddressed event — the sanity gate would pass a defective run")
	}
	if !(Defects{AddressChecked: 10}).Clean() {
		t.Error("Defects.Clean() = false with nothing but a passed address comparison")
	}
	if !(Defects{AddressUnverifiable: 10}).Clean() {
		t.Error("an arm that cannot be address-checked must still be able to pass the gate on its other classes")
	}
}

// The address is read one key per level, with list positions in brackets, and
// the older single-key dotted form still reads the same.
func TestIDTAElementAddress_PerLevelKeys(t *testing.T) {
	for _, tc := range []struct {
		name, keys, want string
	}{
		{"per level", `{"type":"Submodel","value":"urn:sm"},{"type":"SubmodelElementCollection","value":"Nest"},{"type":"Property","value":"P"}`, "Nest.P"},
		{"list position", `{"type":"Submodel","value":"urn:sm"},{"type":"SubmodelElementList","value":"L"},{"type":"SubmodelElementCollection","value":"2"},{"type":"Property","value":"P"}`, "L[2].P"},
		{"legacy dotted", `{"type":"Submodel","value":"urn:sm"},{"type":"SubmodelElement","value":"Nest.P"}`, "Nest.P"},
	} {
		var msg map[string]any
		raw := `{"observableReference":{"type":"ModelReference","keys":[` + tc.keys + `]}}`
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got, ok := idtaElementAddress(msg)
		if !ok || got != tc.want {
			t.Errorf("%s: idtaElementAddress = (%q, %v), want (%q, true)", tc.name, got, ok, tc.want)
		}
	}
	var whole map[string]any
	_ = json.Unmarshal([]byte(`{"observableReference":{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:sm"}]}}`), &whole)
	if got, ok := idtaElementAddress(whole); ok {
		t.Errorf("whole-submodel reference yielded an element address %q", got)
	}
}
