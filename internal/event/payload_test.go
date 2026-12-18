package event

import (
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// testSemantics uses short, distinct values so a test can assert which
// change-type category the mapper selected.
var testSemantics = ChangeTypeSemantics{Created: "C", Updated: "U", Deleted: "D"}

func TestToIDTAPayload_AasCreated(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &AasEvent{
		Type:      AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}

	if p.ChangeType != "C" {
		t.Errorf("ChangeType = %q, want %q (created)", p.ChangeType, "C")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:aas:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:1", got)
	}
	if !p.Timestamp.Equal(ts) {
		t.Errorf("Timestamp = %v, want %v", p.Timestamp, ts)
	}
	if p.Source != nil {
		t.Errorf("Source = %v, want nil (DB-mirror case)", p.Source)
	}

	// Payload is the AAS object's JSON-able map and must carry the id.
	m, ok := p.Payload.(map[string]interface{})
	if !ok {
		t.Fatalf("Payload is %T, want map[string]interface{}", p.Payload)
	}
	if m["id"] != "urn:aas:1" {
		t.Errorf("Payload id = %v, want %q", m["id"], "urn:aas:1")
	}
}

func TestToIDTAPayload_AasDeleted(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	// The MongoDB source synthesises an id-only shell for deletes (no
	// fullDocument), so AssetInformation is nil. The mapper must not try to
	// serialize it (the SDK panics on an incomplete shell).
	ev := &AasEvent{
		Type:      AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "D" {
		t.Errorf("ChangeType = %q, want %q (deleted)", p.ChangeType, "D")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:aas:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:1", got)
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

// The differential AAS events must reach a consumer as a Created or Updated
// that carries the full shell: without payload a consumer cannot map them, and
// a reference removal must never look like a shell delete.
func TestToIDTAPayload_AasDifferentialEventsCarryTheShell(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	shell := aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance))

	cases := []struct {
		name     string
		typ      AasEventType
		wantSemC string
	}{
		{"shell updated", AasUpdated, "U"},
		{"submodel reference added", SmRefAdded, "U"},
		{"submodel reference deleted", SmRefDeleted, "U"},
		{"asset information set", AssetInformationSet, "U"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ToIDTAPayload(&AasEvent{Type: tc.typ, AAS: shell, Timestamp: ts}, Envelope{}, testSemantics)
			if err != nil {
				t.Fatalf("ToIDTAPayload returned error: %v", err)
			}
			if p.ChangeType != tc.wantSemC {
				t.Errorf("ChangeType = %q, want %q", p.ChangeType, tc.wantSemC)
			}
			if got := ObservableReferenceID(p.ObservableReference); got != "urn:aas:1" {
				t.Errorf("ObservableReference = %s, want urn:aas:1", got)
			}
			m, ok := p.Payload.(map[string]interface{})
			if !ok {
				t.Fatalf("Payload is %T, want the shell as map[string]interface{}", p.Payload)
			}
			if m["id"] != "urn:aas:1" {
				t.Errorf("Payload id = %v, want %q", m["id"], "urn:aas:1")
			}
			// The full shell, not an id-only stub: assetInformation is part
			// of every serialisable shell.
			if _, ok := m["assetInformation"]; !ok {
				t.Errorf("Payload %v lacks assetInformation, want the full shell", m)
			}
		})
	}
}

func TestToIDTAPayload_SubmodelCreated(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &SubmodelEvent{
		Type:      SmCreated,
		Submodel:  aastypes.NewSubmodel("urn:sm:1"),
		Timestamp: ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "C" {
		t.Errorf("ChangeType = %q, want %q (created)", p.ChangeType, "C")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1" {
		t.Errorf("ObservableReference = %s, want urn:sm:1", got)
	}
	m, ok := p.Payload.(map[string]interface{})
	if !ok {
		t.Fatalf("Payload is %T, want map[string]interface{}", p.Payload)
	}
	if m["id"] != "urn:sm:1" {
		t.Errorf("Payload id = %v, want %q", m["id"], "urn:sm:1")
	}
}

func TestToIDTAPayload_SubmodelDeleted(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &SubmodelEvent{
		Type:      SmDeleted,
		Submodel:  aastypes.NewSubmodel("urn:sm:1"),
		Timestamp: ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "D" {
		t.Errorf("ChangeType = %q, want %q (deleted)", p.ChangeType, "D")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1" {
		t.Errorf("ObservableReference = %s, want urn:sm:1", got)
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

func TestToIDTAPayload_SubmodelElementUpdated(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	idShort := "temperature"
	prop.SetIDShort(&idShort)
	ev := &SubmodelEvent{
		Type:       SmeUpdated,
		SubmodelID: "urn:sm:1",
		Element:    prop,
		Timestamp:  ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "U" {
		t.Errorf("ChangeType = %q, want %q (updated)", p.ChangeType, "U")
	}
	// The changed element is referenced as a two-key Reference.
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/temperature" {
		t.Errorf("ObservableReference = %s, want urn:sm:1/temperature", got)
	}
	m, ok := p.Payload.(map[string]interface{})
	if !ok {
		t.Fatalf("Payload is %T, want map[string]interface{}", p.Payload)
	}
	if m["idShort"] != "temperature" {
		t.Errorf("Payload idShort = %v, want %q", m["idShort"], "temperature")
	}
}

// A deleted element has no Element to take the idShort from; the reference
// must come from ElementIDShortPath — falling back to the bare submodel id
// would make an element delete indistinguishable from a submodel delete.
func TestToIDTAPayload_SubmodelElementDeleted(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &SubmodelEvent{
		Type:               SmeDeleted,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "temperature",
		Timestamp:          ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "D" {
		t.Errorf("ChangeType = %q, want %q (deleted)", p.ChangeType, "D")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/temperature" {
		t.Errorf("ObservableReference = %s, want urn:sm:1/temperature", got)
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

func TestToIDTAPayload_ConceptDescriptionCreated(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &ConceptDescriptionEvent{
		Type:               CdCreated,
		ConceptDescription: aastypes.NewConceptDescription("urn:cd:1"),
		Timestamp:          ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "C" {
		t.Errorf("ChangeType = %q, want %q (created)", p.ChangeType, "C")
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:cd:1" {
		t.Errorf("ObservableReference = %s, want urn:cd:1", got)
	}
	m, ok := p.Payload.(map[string]interface{})
	if !ok {
		t.Fatalf("Payload is %T, want map[string]interface{}", p.Payload)
	}
	if m["id"] != "urn:cd:1" {
		t.Errorf("Payload id = %v, want %q", m["id"], "urn:cd:1")
	}
}

func TestToIDTAPayload_ConceptDescriptionDeleted(t *testing.T) {
	ts := time.Date(2026, 6, 23, 10, 0, 0, 0, time.UTC)
	ev := &ConceptDescriptionEvent{
		Type:               CdDeleted,
		ConceptDescription: aastypes.NewConceptDescription("urn:cd:1"),
		Timestamp:          ts,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ChangeType != "D" {
		t.Errorf("ChangeType = %q, want %q (deleted)", p.ChangeType, "D")
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

func TestToIDTAPayload_SourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &SubmodelEvent{
		Type:     SmCreated,
		Submodel: aastypes.NewSubmodel("urn:sm:1"),
	}

	p, err := ToIDTAPayload(ev, Envelope{Source: typedRef(t, src)}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.Source); got != "urn:sm:1/Evt" {
		t.Errorf("Source = %v, want reference to the BEE", p.Source)
	}
}

// Envelope.Source must reach the wire as the payload's `source` for AAS
// events exactly as for submodel events — without it the bridge's AAS
// routing could not attribute events to the matched BasicEventElement.
func TestToIDTAPayload_AasSourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &AasEvent{
		Type: AasUpdated,
		AAS:  aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
	}

	p, err := ToIDTAPayload(ev, Envelope{Source: typedRef(t, src)}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.Source); got != "urn:sm:1/Evt" {
		t.Errorf("Source = %v, want reference to the BEE", p.Source)
	}
}

// Envelope.Source must reach the wire as the payload's `source` for
// ConceptDescription events exactly as for submodel and AAS events — without it the bridge's ConceptDescription
// routing could not attribute events to the matched BasicEventElement.
func TestToIDTAPayload_ConceptDescriptionSourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &ConceptDescriptionEvent{
		Type:               CdUpdated,
		ConceptDescription: aastypes.NewConceptDescription("urn:cd:1"),
	}

	p, err := ToIDTAPayload(ev, Envelope{Source: typedRef(t, src)}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.Source); got != "urn:sm:1/Evt" {
		t.Errorf("Source = %v, want reference to the BEE", p.Source)
	}
}

func TestToIDTAPayload_ObservableOverrideWins(t *testing.T) {
	override := ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "SMC_1.Observed")
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "SomethingElse",
	}

	p, err := ToIDTAPayload(ev, Envelope{Observable: typedRef(t, override)}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/SMC_1.Observed" {
		t.Errorf("ObservableReference = %v, want the override", p.ObservableReference)
	}
}

// semRef builds an ExternalReference with one GlobalReference key, the shape
// the SDK serialises a semanticId into.
func semRef(iri string) aastypes.IReference {
	return aastypes.NewReference(aastypes.ReferenceTypesExternalReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, iri)})
}

func wantSemRef(iri string) map[string]any {
	return map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": iri}}}
}

func namedProperty(idShort string) *aastypes.Property {
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(&idShort)
	return prop
}

func namedCollection(idShort string) *aastypes.SubmodelElementCollection {
	smc := aastypes.NewSubmodelElementCollection()
	smc.SetIDShort(&idShort)
	return smc
}

// With an observable override the translation stage owns observableSemanticId:
// it is emitted exactly as set, never re-derived from the payload element.
func TestToIDTAPayload_ObservableSemanticIDCarriedOverWithOverride(t *testing.T) {
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "P",
	}

	p, err := ToIDTAPayload(ev, Envelope{
		Observable:           typedRef(t, ModelReference("Submodel", "urn:sm:1", "Property", "P")),
		ObservableSemanticID: semRef("urn:sem:observable"),
	}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if !reflect.DeepEqual(p.ObservableSemanticID, wantSemRef("urn:sem:observable")) {
		t.Errorf("ObservableSemanticID = %v, want the override's", p.ObservableSemanticID)
	}
}

// Change perspective and passthrough: observableSemanticId is the changed
// element's own semanticId as a Reference, and the reference key carries the
// element's concrete type.
func TestToIDTAPayload_ChangedElementSemanticIDAndKeyType(t *testing.T) {
	smc := namedCollection("SoftwareNameplateInstance")
	smc.SetSemanticID(semRef("urn:sem:swn-instance"))
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		Element:            smc,
		ElementIDShortPath: "SoftwareNameplateInstance",
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	wantRef := ModelReference("Submodel", "urn:sm:1", "SubmodelElementCollection", "SoftwareNameplateInstance")
	if !reflect.DeepEqual(p.ObservableReference, wantRef) {
		t.Errorf("ObservableReference = %v, want %v", p.ObservableReference, wantRef)
	}
	if !reflect.DeepEqual(p.ObservableSemanticID, wantSemRef("urn:sem:swn-instance")) {
		t.Errorf("ObservableSemanticID = %v, want the element's semanticId", p.ObservableSemanticID)
	}
	if p.ChangeType != "U" {
		t.Errorf("ChangeType = %q, want U", p.ChangeType)
	}
	if p.SourceSemanticID != nil {
		t.Errorf("SourceSemanticID = %v, want nil without a BasicEventElement", p.SourceSemanticID)
	}
}

// A delete has no element; its pre-image types the key and supplies the
// semanticId, but never becomes payload.
func TestToIDTAPayload_DeleteUsesPriorElement(t *testing.T) {
	prop := namedProperty("Temperature")
	prop.SetSemanticID(semRef("urn:sem:temp"))
	ev := &SubmodelEvent{
		Type:               SmeDeleted,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "Temperature",
		PriorElement:       prop,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	wantRef := ModelReference("Submodel", "urn:sm:1", "Property", "Temperature")
	if !reflect.DeepEqual(p.ObservableReference, wantRef) {
		t.Errorf("ObservableReference = %v, want %v", p.ObservableReference, wantRef)
	}
	if !reflect.DeepEqual(p.ObservableSemanticID, wantSemRef("urn:sem:temp")) {
		t.Errorf("ObservableSemanticID = %v, want the pre-image's semanticId", p.ObservableSemanticID)
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

// A delete without pre-image uses the key type the source recorded, and
// falls back to the abstract SubmodelElement only when that is unknown too.
func TestToIDTAPayload_DeleteKeyTypeFallbacks(t *testing.T) {
	for _, tc := range []struct{ recorded, want string }{
		{"MultiLanguageProperty", "MultiLanguageProperty"},
		{"", "SubmodelElement"},
	} {
		ev := &SubmodelEvent{Type: SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "Title", ElementKeyType: tc.recorded}
		p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
		if err != nil {
			t.Fatalf("ToIDTAPayload returned error: %v", err)
		}
		want := ModelReference("Submodel", "urn:sm:1", tc.want, "Title")
		if !reflect.DeepEqual(p.ObservableReference, want) {
			t.Errorf("recorded %q: ObservableReference = %v, want %v", tc.recorded, p.ObservableReference, want)
		}
		if p.ObservableSemanticID != nil {
			t.Errorf("recorded %q: ObservableSemanticID = %v, want nil without a pre-image", tc.recorded, p.ObservableSemanticID)
		}
	}
}

// The router sets the matched BasicEventElement's semanticId; it is copied
// verbatim into sourceSemanticId and independent of the change type.
func TestToIDTAPayload_SourceSemanticIDIsTheBEEs(t *testing.T) {
	beeSem := wantSemRef("urn:sem:over-temperature")
	ev := &SubmodelEvent{
		Type:               SmeDeleted,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "P",
	}
	p, err := ToIDTAPayload(ev, Envelope{
		Source:           typedRef(t, ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")),
		SourceSemanticID: semRef("urn:sem:over-temperature"),
	}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if !reflect.DeepEqual(p.SourceSemanticID, beeSem) {
		t.Errorf("SourceSemanticID = %v, want the BEE's semanticId", p.SourceSemanticID)
	}
	if p.ChangeType != "D" {
		t.Errorf("ChangeType = %q, want D", p.ChangeType)
	}
}

// A deep SME event must reference the element one key per level, not by its
// leaf idShort -- otherwise "SMC_1.P" would collapse to "P" and misaddress the
// reference.
func TestToIDTAPayload_DeepElementUsesOneKeyPerLevel(t *testing.T) {
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		Element:            namedProperty("P"),
		ElementIDShortPath: "SMC_1.P",
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	want := ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "SMC_1", "Property", "P")
	if !reflect.DeepEqual(p.ObservableReference, want) {
		t.Errorf("ObservableReference = %v, want %v", p.ObservableReference, want)
	}
}

// A nested element's ancestors are typed from AncestorKeyTypes when the
// source recorded them, so the reference names the collection as a
// SubmodelElementCollection rather than the abstract SubmodelElement. A
// count that does not match the ancestor keys (a path with list positions)
// leaves the derived types.
func TestToIDTAPayload_AncestorKeyTypes(t *testing.T) {
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		Element:            namedProperty("P"),
		ElementIDShortPath: "SMC_1.Ent.P",
		AncestorKeyTypes:   []string{"SubmodelElementCollection", "Entity"},
	}
	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	want := ModelReference("Submodel", "urn:sm:1", "SubmodelElementCollection", "SMC_1", "Entity", "Ent", "Property", "P")
	if !reflect.DeepEqual(p.ObservableReference, want) {
		t.Errorf("ObservableReference = %v, want %v", p.ObservableReference, want)
	}

	ev.AncestorKeyTypes = []string{"SubmodelElementCollection"}
	p, err = ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	want = ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "SMC_1", "SubmodelElement", "Ent", "Property", "P")
	if !reflect.DeepEqual(p.ObservableReference, want) {
		t.Errorf("mismatched count: ObservableReference = %v, want %v", p.ObservableReference, want)
	}
}

func TestElementPathKeys(t *testing.T) {
	for _, tc := range []struct {
		path, leaf string
		want       []string // alternating type, value
	}{
		{"P", "Property", []string{"Property", "P"}},
		{"SMC_1.P", "Property", []string{"SubmodelElement", "SMC_1", "Property", "P"}},
		{"SML_1[0].P", "Property", []string{"SubmodelElementList", "SML_1", "SubmodelElement", "0", "Property", "P"}},
		{"SML_1[3]", "SubmodelElementCollection", []string{"SubmodelElementList", "SML_1", "SubmodelElementCollection", "3"}},
		{"M[0][1]", "Property", []string{"SubmodelElementList", "M", "SubmodelElementList", "0", "Property", "1"}},
	} {
		got := ModelReference(append([]string{}, flattenKeys(ElementPathKeys(tc.path, tc.leaf))...)...)
		want := ModelReference(tc.want...)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("ElementPathKeys(%q) = %v, want %v", tc.path, got, want)
		}
	}
}

func flattenKeys(keys []aasref.Key) []string {
	out := make([]string, 0, 2*len(keys))
	for _, k := range keys {
		out = append(out, k.Type, k.Value)
	}
	return out
}

// Synthesized Sm* events (observable-perspective translation) carry only
// the submodel ID; the mapper must not dereference the nil Submodel.
func TestToIDTAPayload_SmEventNilSubmodelFallsBackToSubmodelID(t *testing.T) {
	ev := &SubmodelEvent{
		Type:       SmUpdated,
		SubmodelID: "urn:sm:1",
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1" {
		t.Errorf("ObservableReference = %s, want urn:sm:1", got)
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil (no submodel, no element)", p.Payload)
	}
}

// A synthesized SmCreated/SmUpdated may carry the observable's state in
// Element (extracted from the post-image); it becomes the payload.
func TestToIDTAPayload_SmEventElementFallbackPayload(t *testing.T) {
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	idShort := "Observed"
	prop.SetIDShort(&idShort)
	ev := &SubmodelEvent{
		Type:       SmUpdated,
		SubmodelID: "urn:sm:1",
		Element:    prop,
	}

	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	m, ok := p.Payload.(map[string]interface{})
	if !ok {
		t.Fatalf("Payload is %T, want map[string]interface{}", p.Payload)
	}
	if m["idShort"] != "Observed" {
		t.Errorf("Payload idShort = %v, want %q", m["idShort"], "Observed")
	}
}

func TestToIDTAPayload_NilEvent(t *testing.T) {
	if _, err := ToIDTAPayload(nil, Envelope{}, testSemantics); err == nil {
		t.Fatal("ToIDTAPayload(nil) returned nil error, want error")
	}
}

// typedRef converts a Reference map built with ModelReference into the SDK
// Reference an Envelope carries.
func typedRef(t *testing.T, m map[string]any) aastypes.IReference {
	t.Helper()
	ref, err := aasref.TypedReference(m)
	if err != nil {
		t.Fatalf("typedRef(%v): %v", m, err)
	}
	return ref
}
