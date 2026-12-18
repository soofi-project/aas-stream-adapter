package event

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

var updateCodecGolden = flag.Bool("update-codec-golden", false, "rewrite testdata/codec-golden.json")

func fromJSON[T any](t *testing.T, s string, from func(any) (T, error)) T {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatal(err)
	}
	out, err := from(v)
	if err != nil {
		t.Fatalf("fixture does not decode: %v", err)
	}
	return out
}

const fullSubmodelJSON = `{
  "modelType": "Submodel", "id": "urn:codec:sm", "idShort": "sm", "kind": "Instance",
  "semanticId": {"type": "ExternalReference", "keys": [{"type": "GlobalReference", "value": "urn:sem:sm"}]},
  "administration": {"version": "1", "revision": "2"},
  "submodelElements": [
    {"modelType": "SubmodelElementCollection", "idShort": "Coll", "value": [
      {"modelType": "Property", "idShort": "p", "valueType": "xs:double", "value": "1.5",
       "qualifiers": [{"type": "q", "valueType": "xs:string", "value": "x"}]},
      {"modelType": "MultiLanguageProperty", "idShort": "mlp",
       "value": [{"language": "en", "text": "hello"}, {"language": "de", "text": "hallo"}]},
      {"modelType": "Range", "idShort": "r", "valueType": "xs:int", "min": "1", "max": "9"}
    ]},
    {"modelType": "SubmodelElementList", "idShort": "L", "typeValueListElement": "Property",
     "valueTypeListElement": "xs:string", "value": [{"modelType": "Property", "valueType": "xs:string", "value": "a"}]},
    {"modelType": "ReferenceElement", "idShort": "ref",
     "value": {"type": "ModelReference", "keys": [{"type": "Submodel", "value": "urn:other"}]}},
    {"modelType": "BasicEventElement", "idShort": "bee", "direction": "output", "state": "on",
     "observed": {"type": "ModelReference", "keys": [{"type": "Submodel", "value": "urn:codec:sm"}]}}
  ]
}`

const fullShellJSON = `{
  "modelType": "AssetAdministrationShell", "id": "urn:codec:aas", "idShort": "aas",
  "assetInformation": {"assetKind": "Instance", "globalAssetId": "urn:asset",
    "specificAssetIds": [{"name": "serial", "value": "42"}]},
  "submodels": [{"type": "ModelReference", "keys": [{"type": "Submodel", "value": "urn:codec:sm"}]}]
}`

const fullCDJSON = `{
  "modelType": "ConceptDescription", "id": "urn:codec:cd", "idShort": "cd",
  "isCaseOf": [{"type": "ExternalReference", "keys": [{"type": "GlobalReference", "value": "urn:case"}]}]
}`

func codecFixtures(t *testing.T) map[string]Event {
	t.Helper()
	sm := fromJSON(t, fullSubmodelJSON, jsonization.SubmodelFromJsonable)
	shell := fromJSON(t, fullShellJSON, jsonization.AssetAdministrationShellFromJsonable)
	cd := fromJSON(t, fullCDJSON, jsonization.ConceptDescriptionFromJsonable)
	ts := time.Date(2026, 11, 20, 12, 0, 0, 123456789, time.UTC)

	return map[string]Event{
		"submodel-created": &SubmodelEvent{Type: SmCreated, Submodel: sm, SubmodelID: sm.ID(), Timestamp: ts},
		"element-updated": &SubmodelEvent{Type: SmeUpdated, Submodel: sm, SubmodelID: sm.ID(),
			Element: sm.SubmodelElements()[0], ElementIDShortPath: "Coll", Timestamp: ts},
		"element-deleted": &SubmodelEvent{Type: SmeDeleted, SubmodelID: sm.ID(),
			ElementIDShortPath: "Coll.p", ElementKeyType: "Property", Timestamp: ts},
		// The ancestor key types are an additive field: the entries above,
		// written without it, keep their bytes.
		"nested-element-deleted": &SubmodelEvent{Type: SmeDeleted, SubmodelID: sm.ID(),
			ElementIDShortPath: "Coll.p", ElementKeyType: "Property",
			AncestorKeyTypes: []string{"SubmodelElementCollection"}, Timestamp: ts},
		"submodel-deleted": &SubmodelEvent{Type: SmDeleted, SubmodelID: sm.ID(), Timestamp: ts},
		"aas-created":      &AasEvent{Type: AasCreated, AAS: shell, Timestamp: ts},
		"aas-asset-information": &AasEvent{Type: AssetInformationSet, AAS: shell,
			AssetInformation: shell.AssetInformation(), Timestamp: ts},
		"aas-submodel-ref": &AasEvent{Type: SmRefAdded, AAS: shell, SubmodelRef: shell.Submodels()[0], Timestamp: ts},
		"cd-created":       &ConceptDescriptionEvent{Type: CdCreated, ConceptDescription: cd, Timestamp: ts},
		"reference-element": &SubmodelEvent{Type: SmeUpdated, Submodel: sm, SubmodelID: sm.ID(), Element: sm.SubmodelElements()[2],
			ElementIDShortPath: "ref", Timestamp: ts},
	}
}

// TestCodecRoundTrip: decoding and re-encoding reproduces the bytes exactly,
// and the decoded event yields the same IDTA payload as the original. The
// second half is what matters downstream; the first catches a field the
// codec forgets in either direction.
func TestCodecRoundTrip(t *testing.T) {
	for name, ev := range codecFixtures(t) {
		t.Run(name, func(t *testing.T) {
			b1, err := Encode(ev)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Decode(b1)
			if err != nil {
				t.Fatal(err)
			}
			b2, err := Encode(got)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(b1, b2) {
				t.Fatalf("round trip changed the encoding\n first %s\nsecond %s", b1, b2)
			}
			if !got.OccurredAt().Equal(ev.OccurredAt()) || got.ChangeType() != ev.ChangeType() {
				t.Fatalf("timestamp/type: got %v %s, want %v %s", got.OccurredAt(), got.ChangeType(), ev.OccurredAt(), ev.ChangeType())
			}
			p1, err1 := ToIDTAPayload(ev, Envelope{}, LoadChangeTypeSemantics())
			p2, err2 := ToIDTAPayload(got, Envelope{}, LoadChangeTypeSemantics())
			if (err1 == nil) != (err2 == nil) {
				t.Fatalf("payload errors differ: %v / %v", err1, err2)
			}
			j1, _ := json.Marshal(p1)
			j2, _ := json.Marshal(p2)
			if !bytes.Equal(j1, j2) {
				t.Fatalf("IDTA payload differs after the round trip\n orig %s\n back %s", j1, j2)
			}
			if bytes.Contains(j2, []byte(`"payload":null`)) && ev.ChangeType() != "SM_DELETED" && ev.ChangeType() != "SME_DELETED" {
				t.Fatalf("full event degraded to id-only: %s", j2)
			}
		})
	}
}

// TestCodecGolden pins the storage format: a change to it would make an
// outbox written by one adapter version unreadable by the next, so it has to
// be deliberate (bump codecVersion, regenerate with -update-codec-golden).
func TestCodecGolden(t *testing.T) {
	fx := codecFixtures(t)
	out := map[string]json.RawMessage{}
	for name, ev := range fx {
		b, err := Encode(ev)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = b
	}
	got, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("testdata", "codec-golden.json")
	if *updateCodecGolden {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(got, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (regenerate with -update-codec-golden): %v", err)
	}
	if !bytes.Equal(bytes.TrimSpace(want), bytes.TrimSpace(got)) {
		t.Fatalf("storage format changed; bump codecVersion and regenerate with -update-codec-golden\n got %s", got)
	}
}

func TestCodecRefusesOtherVersion(t *testing.T) {
	if _, err := Decode([]byte(`{"v":99,"kind":"cd"}`)); err == nil {
		t.Fatal("a row from another storage version must be refused")
	}
}

// TestCodecRoundTripPriorSubmodel: an SmUpdated keeps its PriorSubmodel
// through the outbox, so the bridge can diff a PostgreSQL submodel update
// against it. The field is additive: a row without it decodes with
// PriorSubmodel nil, so codecVersion stays and the golden is unchanged.
func TestCodecRoundTripPriorSubmodel(t *testing.T) {
	sm := fromJSON(t, fullSubmodelJSON, jsonization.SubmodelFromJsonable)
	priorSM := fromJSON(t, `{"modelType": "Submodel", "id": "urn:codec:sm", "idShort": "before",
		"submodelElements": [{"modelType": "Property", "idShort": "p", "valueType": "xs:string", "value": "old"}]}`,
		jsonization.SubmodelFromJsonable)
	ev := &SubmodelEvent{Type: SmUpdated, Submodel: sm, PriorSubmodel: priorSM, Timestamp: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}

	b1, err := Encode(ev)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b1)
	if err != nil {
		t.Fatal(err)
	}
	back := got.(*SubmodelEvent)
	if back.PriorSubmodel == nil {
		t.Fatalf("PriorSubmodel lost in the round trip: %s", b1)
	}
	want, _ := jsonization.ToJsonable(priorSM)
	have, _ := jsonization.ToJsonable(back.PriorSubmodel)
	wj, _ := json.Marshal(want)
	hj, _ := json.Marshal(have)
	if !bytes.Equal(wj, hj) {
		t.Fatalf("PriorSubmodel changed in the round trip\nwant %s\n got %s", wj, hj)
	}
	if b2, _ := Encode(got); !bytes.Equal(b1, b2) {
		t.Fatalf("round trip changed the encoding\n first %s\nsecond %s", b1, b2)
	}

	// A row of an older build has no priorSubmodel key.
	old, err := Encode(&SubmodelEvent{Type: SmUpdated, Submodel: sm, Timestamp: ev.Timestamp})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(old, []byte("priorSubmodel")) {
		t.Fatalf("an event without PriorSubmodel encodes the key: %s", old)
	}
	if dec, err := Decode(old); err != nil || dec.(*SubmodelEvent).PriorSubmodel != nil {
		t.Fatalf("Decode of a row without priorSubmodel = %v, %v; want PriorSubmodel nil", dec, err)
	}

	// The prior state never reaches the IDTA payload.
	p1, _ := ToIDTAPayload(ev, Envelope{}, LoadChangeTypeSemantics())
	ev.PriorSubmodel = nil
	p2, _ := ToIDTAPayload(ev, Envelope{}, LoadChangeTypeSemantics())
	j1, _ := json.Marshal(p1)
	j2, _ := json.Marshal(p2)
	if !bytes.Equal(j1, j2) {
		t.Fatalf("PriorSubmodel changes the IDTA payload\nwith    %s\nwithout %s", j1, j2)
	}
}

// A PostgreSQL delete carries its pre-commit state in PriorSubmodel next to an
// id-only Submodel. The outbox keeps both.
func TestCodecRoundTripDeleteWithPriorSubmodel(t *testing.T) {
	prior := fromJSON(t, `{"modelType": "Submodel", "id": "urn:codec:gone",
		"submodelElements": [{"modelType": "Property", "idShort": "p", "valueType": "xs:string", "value": "old"}]}`,
		jsonization.SubmodelFromJsonable)
	ev := &SubmodelEvent{Type: SmDeleted, Submodel: aastypes.NewSubmodel("urn:codec:gone"), PriorSubmodel: prior,
		Timestamp: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)}
	b, err := Encode(ev)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	back := got.(*SubmodelEvent)
	if back.Type != SmDeleted || back.PriorSubmodel == nil || len(back.PriorSubmodel.SubmodelElements()) != 1 {
		t.Fatalf("decoded %+v, want SmDeleted with its prior submodel", back)
	}
	if back.Submodel == nil || back.Submodel.ID() != "urn:codec:gone" || len(back.Submodel.SubmodelElements()) != 0 {
		t.Fatalf("decoded Submodel %+v, want id-only", back.Submodel)
	}
}
