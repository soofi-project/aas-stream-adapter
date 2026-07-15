package benchmark

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// Encoders must produce identical outer envelope bytes for the same payload
// in ModeJSON, and the ModeJSONBlob output must wrap the payload field as a
// Blob (object, not string) with contentType=application/json and a
// base64-encoded JSON value — byte-for-byte the same wire format the adapter
// in internal/sink/kafka produces.

func TestEncodeJSONProducesNestedPayload(t *testing.T) {
	p := Fixture{Name: "x", Body: PropertyFixture("Prop1")}.Envelope()
	wire, err := Encode(ModeJSON, p)
	if err != nil {
		t.Fatalf("Encode json: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(wire, &raw); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("payload field absent in json mode")
	}
	if got := payloadField[0]; got != '{' {
		t.Errorf("payload field starts with %q, want '{' (nested object)", got)
	}
}

func TestEncodeJSONBlobWrapsPayloadAsBlob(t *testing.T) {
	p := Fixture{Name: "x", Body: PropertyFixture("Prop1")}.Envelope()
	wire, err := Encode(ModeJSONBlob, p)
	if err != nil {
		t.Fatalf("Encode json+blob: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(wire, &raw); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("payload field absent in json+blob mode")
	}
	if got := payloadField[0]; got != '{' {
		t.Errorf("payload field starts with %q, want '{' (Blob object)", got)
	}
	var blob struct {
		ContentType string `json:"contentType"`
		Value       string `json:"value"`
	}
	if err := json.Unmarshal(payloadField, &blob); err != nil {
		t.Fatalf("payload is not a Blob object: %v", err)
	}
	if blob.ContentType != "application/json" {
		t.Errorf("contentType = %q, want application/json", blob.ContentType)
	}
	decoded, err := base64.StdEncoding.DecodeString(blob.Value)
	if err != nil {
		t.Fatalf("blob value not valid base64: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(decoded, &m); err != nil {
		t.Fatalf("decoded blob value not valid JSON: %v", err)
	}
	if m["modelType"] != "Property" {
		t.Errorf("decoded blob modelType = %v, want Property", m["modelType"])
	}
}

func TestEncodeJSONBlobOmitsPayloadForDeletes(t *testing.T) {
	p := Fixture{Name: "x", Body: PropertyFixture("Prop1")}.Envelope()
	p.Payload = nil // delete event
	wire, err := Encode(ModeJSONBlob, p)
	if err != nil {
		t.Fatalf("Encode json+blob: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(wire, &raw); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field present for delete in json+blob mode")
	}
}

// json+blob output must be strictly larger than json output for any non-empty
// payload: base64 adds ~33% plus the Blob envelope framing. This is the
// invariant the benchmark is built to quantify.
func TestJSONBlobIsLargerThanJSON(t *testing.T) {
	for _, fix := range AllFixtures() {
		t.Run(fix.Name, func(t *testing.T) {
			p := fix.Envelope()
			j, err := Encode(ModeJSON, p)
			if err != nil {
				t.Fatalf("Encode json: %v", err)
			}
			b, err := Encode(ModeJSONBlob, p)
			if err != nil {
				t.Fatalf("Encode json+blob: %v", err)
			}
			if len(b) <= len(j) {
				t.Errorf("%s: json+blob = %d bytes <= json = %d bytes (expected strictly larger)",
					fix.Name, len(b), len(j))
			}
		})
	}
}

func TestEncodeRejectsUnknownMode(t *testing.T) {
	p := Fixture{Body: PropertyFixture("P")}.Envelope()
	if _, err := Encode(Mode("xml"), p); err == nil {
		t.Error("expected error for unknown mode")
	}
}

// Decode must round-trip the SourceSemanticID and the payload's modelType
// for both modes — the consumer-facing invariant the benchmark's decode loop
// relies on.
func TestDecodeRoundTrip(t *testing.T) {
	for _, mode := range Modes {
		t.Run(string(mode), func(t *testing.T) {
			p := Fixture{Body: SubmodelFixture(3)}.Envelope()
			wire, err := Encode(mode, p)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := Decode(mode, wire)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if got.SourceSemanticID != p.SourceSemanticID {
				t.Errorf("SourceSemanticID = %q, want %q", got.SourceSemanticID, p.SourceSemanticID)
			}
			if got.Payload["modelType"] != "Submodel" {
				t.Errorf("decoded payload modelType = %v, want Submodel", got.Payload["modelType"])
			}
		})
	}
}

func TestDecodeRejectsUnknownMode(t *testing.T) {
	if _, err := Decode(Mode("xml"), []byte("{}")); err == nil {
		t.Error("expected error for unknown mode")
	}
}

func TestEnvelopeIsStable(t *testing.T) {
	// Envelope must produce a deterministic timestamp and observable reference
	// so encode benchmarks aren't measuring map iteration noise from the
	// envelope itself.
	p := Fixture{Body: PropertyFixture("P")}.Envelope()
	if !p.Timestamp.Equal(time.Unix(1700000000, 0).UTC()) {
		t.Errorf("timestamp = %v, want fixed value", p.Timestamp)
	}
	if (p.ObservableReference["type"]) != "ModelReference" {
		t.Errorf("observableReference type = %v, want ModelReference", p.ObservableReference["type"])
	}
	// Sanity: the observable reference must include a Submodel key with the
	// fixture's id, so the wire payload is realistic in shape.
	keys := p.ObservableReference["keys"].([]any)
	if len(keys) == 0 {
		t.Fatal("observableReference has no keys")
	}
	first := keys[0].(map[string]any)
	if first["value"] != "urn:submodel:bench:1" {
		t.Errorf("first key value = %v, want urn:submodel:bench:1", first["value"])
	}
}

func TestFixturesAreDistinctSizes(t *testing.T) {
	// The three tiers must produce monotonically increasing JSON sizes so the
	// benchmark actually exercises distinct size points.
	sizes := make([]int, 0, 3)
	for _, fix := range AllFixtures() {
		wire, err := Encode(ModeJSON, fix.Envelope())
		if err != nil {
			t.Fatalf("Encode %s: %v", fix.Name, err)
		}
		sizes = append(sizes, len(wire))
	}
	for i := 1; i < len(sizes); i++ {
		if sizes[i] <= sizes[i-1] {
			t.Errorf("size at tier %d (%d) not larger than tier %d (%d)",
				i, sizes[i], i-1, sizes[i-1])
		}
	}
}

func TestSubmodelFixtureElementCount(t *testing.T) {
	for _, n := range []int{0, 1, 5, 50} {
		sm := SubmodelFixture(n)
		elements := sm["submodelElements"].([]any)
		// When n > 0 we always prepend one SMC, so the element count is n.
		// When n == 0 the slice is empty.
		if len(elements) != n {
			t.Errorf("SubmodelFixture(%d) produced %d elements, want %d", n, len(elements), n)
		}
	}
}

func TestPropertyFixtureShape(t *testing.T) {
	p := PropertyFixture("Temp")
	if p["modelType"] != "Property" {
		t.Errorf("modelType = %v, want Property", p["modelType"])
	}
	if p["valueType"] != "xs:string" {
		t.Errorf("valueType = %v, want xs:string", p["valueType"])
	}
	if !strings.Contains(p["idShort"].(string), "Temp") {
		t.Errorf("idShort = %v, want to contain Temp", p["idShort"])
	}
}
