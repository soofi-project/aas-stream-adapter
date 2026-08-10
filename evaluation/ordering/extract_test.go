package ordering

import (
	"strings"
	"testing"
)

// basyxSMEUpdated is the shape BaSyx Java's Kafka/MQTT repository features
// publish, verified live during the write-path bring-up (see
// docs/knowledge/findings/mongodb/basyx-java-kafka-feature.md).
const basyxSMEUpdated = `{
  "type": "SME_UPDATED",
  "id": "urn:submodel:probe",
  "smElement": {"modelType": "Property", "value": "1000042", "valueType": "xs:int", "idShort": "OrderingProbe"},
  "smElementPath": "OrderingProbe"
}`

// idtaSmeUpdated is the adapter's IDTAEventPayload for an element update: the
// changed SubmodelElement sits in "payload".
const idtaSmeUpdated = `{
  "sourceSemanticId": "https://admin-shell.io/idta/Events/ChangeType/Update/1/0",
  "observableReference": {"type": "ModelReference", "keys": [
    {"type": "Submodel", "value": "urn:submodel:probe"},
    {"type": "Property", "value": "OrderingProbe"}]},
  "timestamp": "2026-08-10T12:00:00Z",
  "payload": {"modelType": "Property", "idShort": "OrderingProbe", "value": "1000042", "valueType": "xs:int"}
}`

func TestExtractValue_BasyxSMEUpdated(t *testing.T) {
	got, ok, err := ExtractValue(SchemaBasyx, "OrderingProbe", []byte(basyxSMEUpdated))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok {
		t.Fatal("event about the target element was skipped")
	}
	if got != 1000042 {
		t.Errorf("value = %d, want 1000042", got)
	}
}

func TestExtractValue_BasyxEventForAnotherElementIsSkipped(t *testing.T) {
	raw := strings.ReplaceAll(basyxSMEUpdated, "OrderingProbe", "SomethingElse")

	_, ok, err := ExtractValue(SchemaBasyx, "OrderingProbe", []byte(raw))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Error("event about a different element was counted")
	}
}

func TestExtractValue_BasyxSMCreatedCarriesNoElementAndIsSkipped(t *testing.T) {
	// Seeding produces SM_CREATED events on the same topic; they have no
	// smElement and must not abort the run.
	raw := `{"type": "SM_CREATED", "id": "urn:submodel:probe"}`

	_, ok, err := ExtractValue(SchemaBasyx, "OrderingProbe", []byte(raw))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Error("SM_CREATED yielded a value")
	}
}

func TestExtractValue_IDTAElementPayload(t *testing.T) {
	got, ok, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte(idtaSmeUpdated))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok {
		t.Fatal("event about the target element was skipped")
	}
	if got != 1000042 {
		t.Errorf("value = %d, want 1000042", got)
	}
}

func TestExtractValue_IDTAWholeSubmodelPayload(t *testing.T) {
	// When the adapter cannot diff (no pre-image) it falls back to a whole
	// submodel payload. The target element is then nested in submodelElements
	// and the value is still recoverable — dropping these would show up as
	// fabricated loss in the CDC arm.
	raw := `{
	  "observableReference": {"type": "ModelReference", "keys": [{"type": "Submodel", "value": "urn:submodel:probe"}]},
	  "payload": {"modelType": "Submodel", "id": "urn:submodel:probe", "submodelElements": [
	    {"modelType": "Property", "idShort": "Other", "value": "7", "valueType": "xs:int"},
	    {"modelType": "Property", "idShort": "OrderingProbe", "value": "2000007", "valueType": "xs:int"}]}
	}`

	got, ok, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte(raw))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok {
		t.Fatal("target element in a whole-submodel payload was skipped")
	}
	if got != 2000007 {
		t.Errorf("value = %d, want 2000007", got)
	}
}

func TestExtractValue_IDTADeleteWithoutPayloadIsSkipped(t *testing.T) {
	raw := `{"sourceSemanticId": "https://admin-shell.io/idta/Events/ChangeType/Delete/1/0",
	         "observableReference": {"type": "ModelReference", "keys": []}}`

	_, ok, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte(raw))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Error("payload-less event yielded a value")
	}
}

func TestExtractValue_AcceptsANumericValue(t *testing.T) {
	// AAS JSON renders Property values as strings, but a producer that emits a
	// bare JSON number encodes the same commit — refusing it would count the
	// commit as lost.
	raw := `{"payload": {"modelType": "Property", "idShort": "OrderingProbe", "value": 1000042}}`

	got, ok, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte(raw))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok || got != 1000042 {
		t.Errorf("value = %d, ok = %v, want 1000042, true", got, ok)
	}
}

func TestExtractValue_NonIntegerValueIsAnError(t *testing.T) {
	// The target is chosen with an integer valueType. A non-integer value means
	// the wrong element is being measured, which must be loud rather than
	// silently reduce the sample.
	raw := `{"payload": {"modelType": "Property", "idShort": "OrderingProbe", "value": "55.0"}}`

	if _, _, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte(raw)); err == nil {
		t.Fatal("expected an error for a non-integer value")
	}
}

func TestExtractValue_MalformedJSONIsAnError(t *testing.T) {
	if _, _, err := ExtractValue(SchemaIDTA, "OrderingProbe", []byte("not json")); err == nil {
		t.Fatal("expected an error for malformed JSON")
	}
}

func TestExtractValue_UnknownSchemaIsAnError(t *testing.T) {
	if _, _, err := ExtractValue(Schema("nonsense"), "OrderingProbe", []byte(idtaSmeUpdated)); err == nil {
		t.Fatal("expected an error for an unknown schema")
	}
}

func TestExtractSequence_KeepsBrokerOrderAndSkipsForeignEvents(t *testing.T) {
	first := strings.ReplaceAll(basyxSMEUpdated, "1000042", "1000001")
	second := strings.ReplaceAll(basyxSMEUpdated, "1000042", "1000002")
	foreign := strings.ReplaceAll(basyxSMEUpdated, "OrderingProbe", "SomethingElse")

	values, skipped, err := ExtractSequence(SchemaBasyx, "OrderingProbe", [][]byte{
		[]byte(second), []byte(foreign), []byte(first),
	})

	if err != nil {
		t.Fatalf("ExtractSequence: %v", err)
	}
	if skipped != 1 {
		t.Errorf("skipped = %d, want 1", skipped)
	}
	want := []int64{1000002, 1000001}
	if len(values) != len(want) || values[0] != want[0] || values[1] != want[1] {
		t.Errorf("values = %v, want %v", values, want)
	}
}

func TestParseSchema(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want Schema
		ok   bool
	}{
		{"basyx", SchemaBasyx, true},
		{"idta", SchemaIDTA, true},
		{"BaSyx", SchemaBasyx, true},
		{"", "", false},
		{"protobuf", "", false},
	} {
		got, err := ParseSchema(tc.in)
		if tc.ok && err != nil {
			t.Errorf("ParseSchema(%q): %v", tc.in, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("ParseSchema(%q): expected an error", tc.in)
		}
		if tc.ok && got != tc.want {
			t.Errorf("ParseSchema(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
