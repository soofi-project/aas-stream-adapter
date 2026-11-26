package event

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// An outbox row written by an earlier build may still carry the routing keys
// the envelope used to hold (always empty before routing). They are ignored,
// so such a row decodes under the same codec version.
func TestDecodeIgnoresRoutingKeysOfEarlierRows(t *testing.T) {
	row := `{"v":1,"kind":"submodel","type":4,"ts":"2026-11-20T12:00:00Z","submodelId":"urn:sm","elementPath":"P",` +
		`"sourceReference":{"type":"ModelReference"},"observableOverride":{"type":"ModelReference"},` +
		`"sourceSemanticId":{"type":"ExternalReference"},"observableSemanticId":{"type":"ExternalReference"}}`
	ev, err := Decode([]byte(row))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	sme, ok := ev.(*SubmodelEvent)
	if !ok || sme.Type != SmeUpdated || sme.SubmodelID != "urn:sm" || sme.ElementIDShortPath != "P" {
		t.Fatalf("decoded %+v", ev)
	}
}

// The zero Envelope is the passthrough case: no BasicEventElement, so neither
// source nor sourceSemanticId reaches the wire, and no commit id.
func TestToIDTAPayload_ZeroEnvelopeOmitsSource(t *testing.T) {
	ev := &SubmodelEvent{Type: SmCreated, Submodel: aastypes.NewSubmodel("urn:sm:1")}
	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	if p.Source != nil || p.SourceSemanticID != nil || p.CommitID != "" {
		t.Errorf("source=%v sourceSemanticId=%v commitId=%q, want all empty", p.Source, p.SourceSemanticID, p.CommitID)
	}
	raw, _ := json.Marshal(p)
	for _, key := range []string{`"source"`, `"sourceSemanticId"`, `"commitId"`, `"subjectId"`} {
		if strings.Contains(string(raw), key) {
			t.Errorf("wire carries %s, want it omitted: %s", key, raw)
		}
	}
}

// The envelope's commit id travels to the wire.
func TestToIDTAPayload_CommitIDFromEnvelope(t *testing.T) {
	ev := &SubmodelEvent{Type: SmCreated, Submodel: aastypes.NewSubmodel("urn:sm:1")}
	p, err := ToIDTAPayload(ev, Envelope{CommitID: "0/16B3748"}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	if p.CommitID != "0/16B3748" {
		t.Errorf("CommitID = %q, want the envelope's", p.CommitID)
	}
}

// Part 1 types timestamp as DateTimeUtc. A commit time in another zone (a
// PostgreSQL commit time arrives in the process's local zone) goes out as
// the same instant in UTC, with the "Z" suffix.
func TestToIDTAPayload_TimestampIsUTC(t *testing.T) {
	cet := time.FixedZone("CET", 3600)
	local := time.Date(2026, 11, 26, 13, 30, 0, 123000000, cet)
	ev := &SubmodelEvent{Type: SmCreated, Submodel: aastypes.NewSubmodel("urn:sm:1"), Timestamp: local}
	p, err := ToIDTAPayload(ev, Envelope{}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	if p.Timestamp.Location() != time.UTC || !p.Timestamp.Equal(local) {
		t.Errorf("Timestamp = %v, want %v in UTC", p.Timestamp, local)
	}
	raw, _ := json.Marshal(p)
	if !strings.Contains(string(raw), `"timestamp":"2026-11-26T12:30:00.123Z"`) {
		t.Errorf("wire timestamp not UTC: %s", raw)
	}
}

// Without an observable override the mapper derives observableReference and
// observableSemanticId from the changed element and ignores a stray
// ObservableSemanticID.
func TestToIDTAPayload_ObservableSemanticIDIgnoredWithoutOverride(t *testing.T) {
	prop := namedProperty("P")
	prop.SetSemanticID(semRef("urn:sem:changed"))
	ev := &SubmodelEvent{Type: SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "P", Element: prop}
	p, err := ToIDTAPayload(ev, Envelope{ObservableSemanticID: semRef("urn:sem:stray")}, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(p.ObservableSemanticID, wantSemRef("urn:sem:changed")) {
		t.Errorf("ObservableSemanticID = %v, want the changed element's", p.ObservableSemanticID)
	}
}

// With an override, a nil ObservableSemanticID omits the field rather than
// falling back to the changed element's semanticId.
func TestToIDTAPayload_OverrideWithoutSemanticIDOmitsIt(t *testing.T) {
	prop := namedProperty("Child")
	prop.SetSemanticID(semRef("urn:sem:child"))
	ev := &SubmodelEvent{Type: SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Child", Element: prop}
	env := Envelope{Observable: typedRef(t, ModelReference("Submodel", "urn:sm:1", "SubmodelElementCollection", "C"))}
	p, err := ToIDTAPayload(ev, env, testSemantics)
	if err != nil {
		t.Fatal(err)
	}
	if p.ObservableSemanticID != nil {
		t.Errorf("ObservableSemanticID = %v, want omitted", p.ObservableSemanticID)
	}
	if got := ObservableReferenceID(p.ObservableReference); got != "urn:sm:1/C" {
		t.Errorf("ObservableReference = %q, want the override", got)
	}
}

// A reference set on the envelope that the SDK cannot serialise fails the
// mapping instead of silently dropping `source`.
func TestToIDTAPayload_UnserialisableSourceFails(t *testing.T) {
	bad := aastypes.NewReference(aastypes.ReferenceTypesModelReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypes(999), "x")})
	ev := &SubmodelEvent{Type: SmCreated, Submodel: aastypes.NewSubmodel("urn:sm:1")}
	if p, err := ToIDTAPayload(ev, Envelope{Source: bad}, testSemantics); err == nil {
		t.Fatalf("ToIDTAPayload = %+v, want an error for an unserialisable source", p)
	}
}

// subjectId decodes as the Reference Part 1 types it, and the plain string
// earlier producers wrote is read as an ExternalReference instead of failing
// the whole payload on the IN path.
func TestUnmarshal_SubjectIDAcceptsReferenceAndString(t *testing.T) {
	ref := `{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:subject:1"}]}`
	for name, raw := range map[string]string{
		"reference": `{"observableReference":{},"timestamp":"2026-01-01T00:00:00Z","subjectId":` + ref + `}`,
		"string":    `{"observableReference":{},"timestamp":"2026-01-01T00:00:00Z","subjectId":"urn:subject:1"}`,
	} {
		var p IDTAEventPayload
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			t.Fatalf("%s: Unmarshal: %v", name, err)
		}
		if got := ObservableReferenceID(p.SubjectID); got != "urn:subject:1" {
			t.Errorf("%s: subjectId = %v, want urn:subject:1", name, p.SubjectID)
		}
		if p.SubjectID["type"] != "ExternalReference" {
			t.Errorf("%s: subjectId type = %v, want ExternalReference", name, p.SubjectID["type"])
		}
	}
	var none IDTAEventPayload
	if err := json.Unmarshal([]byte(`{"observableReference":{},"timestamp":"2026-01-01T00:00:00Z"}`), &none); err != nil || none.SubjectID != nil {
		t.Errorf("absent subjectId = %v, %v, want nil", none.SubjectID, err)
	}
}
