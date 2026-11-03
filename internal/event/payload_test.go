package event

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}

	if p.SourceSemanticID != "C" {
		t.Errorf("SourceSemanticID = %q, want %q (created)", p.SourceSemanticID, "C")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "D" {
		t.Errorf("SourceSemanticID = %q, want %q (deleted)", p.SourceSemanticID, "D")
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
		{"submodel reference added", SmRefAdded, "C"},
		{"submodel reference deleted", SmRefDeleted, "U"},
		{"asset information set", AssetInformationSet, "U"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ToIDTAPayload(&AasEvent{Type: tc.typ, AAS: shell, Timestamp: ts}, testSemantics)
			if err != nil {
				t.Fatalf("ToIDTAPayload returned error: %v", err)
			}
			if p.SourceSemanticID != tc.wantSemC {
				t.Errorf("SourceSemanticID = %q, want %q", p.SourceSemanticID, tc.wantSemC)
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "C" {
		t.Errorf("SourceSemanticID = %q, want %q (created)", p.SourceSemanticID, "C")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "D" {
		t.Errorf("SourceSemanticID = %q, want %q (deleted)", p.SourceSemanticID, "D")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "U" {
		t.Errorf("SourceSemanticID = %q, want %q (updated)", p.SourceSemanticID, "U")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "D" {
		t.Errorf("SourceSemanticID = %q, want %q (deleted)", p.SourceSemanticID, "D")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "C" {
		t.Errorf("SourceSemanticID = %q, want %q (created)", p.SourceSemanticID, "C")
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

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.SourceSemanticID != "D" {
		t.Errorf("SourceSemanticID = %q, want %q (deleted)", p.SourceSemanticID, "D")
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
	}
}

func TestToIDTAPayload_SourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &SubmodelEvent{
		Type:            SmCreated,
		Submodel:        aastypes.NewSubmodel("urn:sm:1"),
		SourceReference: src,
	}

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.Source); got != "urn:sm:1/Evt" {
		t.Errorf("Source = %v, want reference to the BEE", p.Source)
	}
}

// AasEvent.SourceReference must reach the wire as the payload's `source`,
// exactly like SubmodelEvent.SourceReference — without it the bridge's AAS
// routing could not attribute events to the matched BasicEventElement.
func TestToIDTAPayload_AasSourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &AasEvent{
		Type:            AasUpdated,
		AAS:             aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		SourceReference: src,
	}

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.Source); got != "urn:sm:1/Evt" {
		t.Errorf("Source = %v, want reference to the BEE", p.Source)
	}
}

// ConceptDescriptionEvent.SourceReference must reach the wire as the
// payload's `source`, exactly like SubmodelEvent.SourceReference and
// AasEvent.SourceReference — without it the bridge's ConceptDescription
// routing could not attribute events to the matched BasicEventElement.
func TestToIDTAPayload_ConceptDescriptionSourceReferenceEmitted(t *testing.T) {
	src := ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	ev := &ConceptDescriptionEvent{
		Type:               CdUpdated,
		ConceptDescription: aastypes.NewConceptDescription("urn:cd:1"),
		SourceReference:    src,
	}

	p, err := ToIDTAPayload(ev, testSemantics)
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
		ObservableOverride: override,
	}

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/SMC_1.Observed" {
		t.Errorf("ObservableReference = %v, want the override", p.ObservableReference)
	}
}

func TestToIDTAPayload_ObservableSemanticIDCarriedOver(t *testing.T) {
	ev := &SubmodelEvent{
		Type:                 SmeUpdated,
		SubmodelID:           "urn:sm:1",
		ElementIDShortPath:   "P",
		ObservableSemanticID: "urn:sem:observable",
	}

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if p.ObservableSemanticID != "urn:sem:observable" {
		t.Errorf("ObservableSemanticID = %q, want urn:sem:observable", p.ObservableSemanticID)
	}
}

// A deep SME event must reference the element by its full idShort path, not
// the leaf idShort — otherwise "SMC_1.P" would collapse to "P" and misaddress
// the reference.
func TestToIDTAPayload_DeepElementUsesFullPath(t *testing.T) {
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	idShort := "P"
	prop.SetIDShort(&idShort)
	ev := &SubmodelEvent{
		Type:               SmeUpdated,
		SubmodelID:         "urn:sm:1",
		Element:            prop,
		ElementIDShortPath: "SMC_1.P",
	}

	p, err := ToIDTAPayload(ev, testSemantics)
	if err != nil {
		t.Fatalf("ToIDTAPayload returned error: %v", err)
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/SMC_1.P" {
		t.Errorf("ObservableReference = %s, want urn:sm:1/SMC_1.P", got)
	}
}

// Synthesized Sm* events (observable-perspective translation) carry only
// the submodel ID; the mapper must not dereference the nil Submodel.
func TestToIDTAPayload_SmEventNilSubmodelFallsBackToSubmodelID(t *testing.T) {
	ev := &SubmodelEvent{
		Type:       SmUpdated,
		SubmodelID: "urn:sm:1",
	}

	p, err := ToIDTAPayload(ev, testSemantics)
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

	p, err := ToIDTAPayload(ev, testSemantics)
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
	if _, err := ToIDTAPayload(nil, testSemantics); err == nil {
		t.Fatal("ToIDTAPayload(nil) returned nil error, want error")
	}
}
