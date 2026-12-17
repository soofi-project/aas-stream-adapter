package ordering

import (
	"fmt"
	"strings"
	"testing"
)

// basyxSMEUpdated is the shape BaSyx Java's *Kafka* repository feature
// publishes, verified live during the write-path bring-up. The MQTT
// feature publishes something else entirely — see basyxMQTTElementUpdated.
const basyxSMEUpdated = `{
  "type": "SME_UPDATED",
  "id": "urn:submodel:probe",
  "smElement": {"modelType": "Property", "value": "1000042", "valueType": "xs:int", "idShort": "OrderingProbe"},
  "smElementPath": "OrderingProbe"
}`

// basyxMQTTElementUpdated is a message captured verbatim off the broker during
// the MQTT bring-up on milestone-10 — payload as BaSyx wrote it, whitespace
// included — on
//
//	sm-repository/sm-repo/submodels/dXJuOm9yZGVyaW5nOm1xdHQ6cHJvYmU6c3VibW9kZWw/submodelElements/OrderingProbe/updated
//
// milestone-17 publishes the same body, a bare pretty-printed SubmodelElement,
// on .../value/updated instead (re-observed 2026-12-12).
//
// after a single PATCH of OrderingProbe to "42". There is no envelope: the body
// is the SubmodelElement itself, and nothing in it names the submodel. A
// hand-written sample would have hidden exactly that.
const basyxMQTTElementUpdated = `{
  "modelType" : "Property",
  "value" : "42",
  "valueType" : "xs:long",
  "idShort" : "OrderingProbe"
}`

// basyxMQTTSubmodelCreated is the other message that capture produced, on
// `sm-repository/sm-repo/submodels/created` — a whole Submodel, no value.
const basyxMQTTSubmodelCreated = `{
  "modelType" : "Submodel",
  "kind" : "Instance",
  "id" : "urn:ordering:mqtt:probe:submodel",
  "idShort" : "MqttProbe",
  "submodelElements" : [ {
    "modelType" : "Property",
    "value" : "0",
    "valueType" : "xs:long",
    "idShort" : "OrderingProbe"
  } ]
}`

// idtaSmeUpdated is the adapter's IDTAEventPayload for an element update: the
// changed SubmodelElement sits in "payload".
const idtaSmeUpdated = `{
  "changeType": "https://www.AAS.io/Event/update",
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

// basyxSMEUpdatedM17 is the Kafka envelope as 2.0.0-milestone-17 publishes it.
// Key set, key order, nesting and " : " formatting are verbatim from
// TestBasyxJavaPreflight's record on 2026-12-12. Every leaf value except
// modelType and type is replaced by the probe's: id, idShort and smElementPath,
// and an xs:int value instead of the preflight's xs:string. The m10 fixture
// above has the same keys in another order, so this adds key-order and
// formatting coverage, not new fields.
const basyxSMEUpdatedM17 = `{
  "id" : "urn:submodel:probe",
  "smElement" : {
    "modelType" : "Property",
    "idShort" : "OrderingProbe",
    "value" : "1000042",
    "valueType" : "xs:int"
  },
  "smElementPath" : "OrderingProbe",
  "type" : "SME_UPDATED"
}`

func TestExtractValue_BasyxSMEUpdatedOnMilestone17(t *testing.T) {
	got, ok, err := ExtractValue(SchemaBasyx, "OrderingProbe", []byte(basyxSMEUpdatedM17))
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
	raw := `{"changeType": "https://www.AAS.io/Event/delete",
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

func TestExtractValue_BasyxMQTTBareElement(t *testing.T) {
	got, ok, err := ExtractValue(SchemaBasyxMQTT, "OrderingProbe", []byte(basyxMQTTElementUpdated))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok {
		t.Fatal("captured element update was skipped")
	}
	if got != 42 {
		t.Errorf("value = %d, want 42", got)
	}
}

// The MQTT body carries only the trailing idShort of a nested path, so the
// guard has to compare against that rather than against the whole path — a
// PATCH on "Nest.Inner" publishes idShort "Inner" (observed).
func TestExtractValue_BasyxMQTTNestedElementMatchesOnLastSegment(t *testing.T) {
	nested := strings.ReplaceAll(basyxMQTTElementUpdated, "OrderingProbe", "Inner")

	got, ok, err := ExtractValue(SchemaBasyxMQTT, "Nest.Inner", []byte(nested))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if !ok {
		t.Fatal("nested element update was skipped")
	}
	if got != 42 {
		t.Errorf("value = %d, want 42", got)
	}
}

func TestExtractValue_BasyxMQTTForeignElementIsSkipped(t *testing.T) {
	foreign := strings.ReplaceAll(basyxMQTTElementUpdated, "OrderingProbe", "SomethingElse")

	_, ok, err := ExtractValue(SchemaBasyxMQTT, "OrderingProbe", []byte(foreign))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Fatal("an update of another element was scored as the probe")
	}
}

// A submodel-level event should never reach a per-element subscription, but if
// one does it must skip rather than abort the run.
func TestExtractValue_BasyxMQTTSubmodelCreatedIsSkipped(t *testing.T) {
	_, ok, err := ExtractValue(SchemaBasyxMQTT, "OrderingProbe", []byte(basyxMQTTSubmodelCreated))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Fatal("a submodel-created event was scored as a probe value")
	}
}

// The idShort guard is only one of the two ways a message skips. A body that
// passes the guard but carries no value must skip as well, not abort the run —
// aborting is reserved for a payload nobody can read.
func TestExtractValue_BasyxMQTTMatchingElementWithoutAValueIsSkipped(t *testing.T) {
	_, ok, err := ExtractValue(SchemaBasyxMQTT, "OrderingProbe",
		[]byte(`{"modelType":"Property","valueType":"xs:long","idShort":"OrderingProbe"}`))

	if err != nil {
		t.Fatalf("ExtractValue: %v", err)
	}
	if ok {
		t.Fatal("an element event without a value was scored as a probe value")
	}
}

func TestBasyxSchema_FollowsTheTransport(t *testing.T) {
	if got := BasyxSchema(TransportKafka); got != SchemaBasyx {
		t.Errorf("BasyxSchema(kafka) = %q, want %q", got, SchemaBasyx)
	}
	if got := BasyxSchema(TransportMQTT); got != SchemaBasyxMQTT {
		t.Errorf("BasyxSchema(mqtt) = %q, want %q", got, SchemaBasyxMQTT)
	}
}

func TestParseSchema(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want Schema
		ok   bool
	}{
		{"basyx", SchemaBasyx, true},
		{"basyx-mqtt", SchemaBasyxMQTT, true},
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

// The value, nested and rename workloads' element-granular events: a PATCH of
// the probe is reported at the probe, with one key per level, so the
// differential branch reads it with its full address; a renamed collection is
// created under its new name, with the probe inside.
func TestExtractIDTA_ElementGranularShapes(t *testing.T) {
	leaf := func(keys, value string) string {
		return `{"changeType": "https://www.AAS.io/Event/update",
		  "observableReference": {"type": "ModelReference", "keys": [{"type": "Submodel", "value": "sm"}` + keys + `]},
		  "payload": {"idShort": "OrderingProbe", "modelType": "Property", "valueType": "xs:string", "value": "` + value + `"}}`
	}
	coll := `,{"type": "SubmodelElementCollection", "value": "%s"}`
	prop := `,{"type": "Property", "value": "OrderingProbe"}`
	for _, c := range []struct {
		name, elementPath, msg, wantPath string
		want                             int64
	}{
		{"top-level value", "OrderingProbe", leaf(prop, "7"), "OrderingProbe", 7},
		{"nested in Payload", "Payload.OrderingProbe", leaf(fmt.Sprintf(coll, "Payload")+prop, "8"), "Payload.OrderingProbe", 8},
		{"rename workload before the rename", "OrderingNest.OrderingProbe", leaf(fmt.Sprintf(coll, "OrderingNest")+prop, "9"), "OrderingNest.OrderingProbe", 9},
		{"renamed collection created", "OrderingNest.OrderingProbe",
			`{"changeType": "https://www.AAS.io/Event/create",
			  "observableReference": {"type": "ModelReference", "keys": [{"type": "Submodel", "value": "sm"}` + fmt.Sprintf(coll, "OrderingNestRenamed") + `]},
			  "payload": {"idShort": "OrderingNestRenamed", "modelType": "SubmodelElementCollection", "value": [
			    {"idShort": "OrderingProbe", "modelType": "Property", "valueType": "xs:string", "value": "10"}]}}`,
			"OrderingNestRenamed.OrderingProbe", 10},
	} {
		t.Run(c.name, func(t *testing.T) {
			p, ok, err := ExtractProbe(SchemaIDTA, c.elementPath, []byte(c.msg))
			if err != nil || !ok || p.Value != c.want || p.Path != c.wantPath || !p.PathKnown {
				t.Fatalf("probe = %+v ok=%v err=%v, want %d at %s", p, ok, err, c.want, c.wantPath)
			}
		})
	}
}
