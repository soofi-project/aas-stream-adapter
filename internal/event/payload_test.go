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
	if p.ObservableReference != "urn:aas:1" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:aas:1")
	}
	if !p.Timestamp.Equal(ts) {
		t.Errorf("Timestamp = %v, want %v", p.Timestamp, ts)
	}
	if p.Source != "" {
		t.Errorf("Source = %q, want empty (DB-mirror case)", p.Source)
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
	if p.ObservableReference != "urn:aas:1" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:aas:1")
	}
	if p.Payload != nil {
		t.Errorf("Payload = %v, want nil for a delete", p.Payload)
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
	if p.ObservableReference != "urn:sm:1" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:sm:1")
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
	if p.ObservableReference != "urn:sm:1" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:sm:1")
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
	// The changed element is referenced by submodel id + its idShort.
	if p.ObservableReference != "urn:sm:1/temperature" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:sm:1/temperature")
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
	if p.ObservableReference != "urn:sm:1/temperature" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:sm:1/temperature")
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
	if p.ObservableReference != "urn:cd:1" {
		t.Errorf("ObservableReference = %q, want %q", p.ObservableReference, "urn:cd:1")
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

func TestToIDTAPayload_NilEvent(t *testing.T) {
	if _, err := ToIDTAPayload(nil, testSemantics); err == nil {
		t.Fatal("ToIDTAPayload(nil) returned nil error, want error")
	}
}
