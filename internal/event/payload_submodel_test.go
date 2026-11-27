package event_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/wire"
)

// postImageFixture is a submodel whose post-image an element event may carry
// in the observable perspective, and one of its elements.
func postImageFixture(t *testing.T) (aastypes.ISubmodel, aastypes.ISubmodelElement) {
	t.Helper()
	sm, err := jsonization.SubmodelFromJsonable(map[string]any{
		"modelType": "Submodel", "id": "urn:post:sm", "idShort": "sm",
		"semanticId": map[string]any{"type": "ExternalReference", "keys": []any{
			map[string]any{"type": "GlobalReference", "value": "urn:sem:submodel"}}},
		"submodelElements": []any{
			map[string]any{"modelType": "Property", "idShort": "Temp", "valueType": "xs:double", "value": "21.5",
				"semanticId": map[string]any{"type": "ExternalReference", "keys": []any{
					map[string]any{"type": "GlobalReference", "value": "urn:sem:temp"}}}},
			map[string]any{"modelType": "Property", "idShort": "Other", "valueType": "xs:string", "value": "x"},
		},
	})
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	return sm, sm.SubmodelElements()[0]
}

// TestToIDTAPayload_ElementEventIgnoresSubmodel pins that attaching the
// submodel's post-image to an element event (the observable perspective's
// AttachSubmodelPostImage) changes nothing on the wire of the change
// perspective: payload, observableReference, observableSemanticId, changeType
// and timestamp are built from Element/PriorElement alone, in every encoding.
func TestToIDTAPayload_ElementEventIgnoresSubmodel(t *testing.T) {
	sm, el := postImageFixture(t)
	ts := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	sem := event.ChangeTypeSemantics{Created: "C", Updated: "U", Deleted: "D"}

	cases := map[string]event.SubmodelEvent{
		"created": {Type: event.SmeCreated, SubmodelID: sm.ID(), Element: el, ElementIDShortPath: "Temp", Timestamp: ts},
		"updated": {Type: event.SmeUpdated, SubmodelID: sm.ID(), Element: el, ElementIDShortPath: "Temp", Timestamp: ts},
		"deleted": {Type: event.SmeDeleted, SubmodelID: sm.ID(), PriorElement: el, ElementIDShortPath: "Gone", Timestamp: ts},
		"deleted-keytype-only": {Type: event.SmeDeleted, SubmodelID: sm.ID(), ElementKeyType: "Property",
			ElementIDShortPath: "Gone", Timestamp: ts},
	}
	encodings := []wire.Encoding{wire.EncodingJSON, wire.EncodingJSONString, wire.EncodingJSONBase64, wire.EncodingJSONBlob}

	for name, base := range cases {
		t.Run(name, func(t *testing.T) {
			without := base
			with := base
			with.Submodel = sm

			pWithout, err := event.ToIDTAPayload(&without, event.Envelope{}, sem)
			if err != nil {
				t.Fatal(err)
			}
			pWith, err := event.ToIDTAPayload(&with, event.Envelope{}, sem)
			if err != nil {
				t.Fatal(err)
			}
			if pWith.ChangeType != pWithout.ChangeType || !pWith.Timestamp.Equal(pWithout.Timestamp) {
				t.Fatalf("changeType/timestamp differ: %s %v vs %s %v",
					pWith.ChangeType, pWith.Timestamp, pWithout.ChangeType, pWithout.Timestamp)
			}
			for _, enc := range encodings {
				encode, err := wire.EncoderFor(enc)
				if err != nil {
					t.Fatal(err)
				}
				bWithout, err := encode(pWithout)
				if err != nil {
					t.Fatalf("%s without submodel: %v", enc, err)
				}
				bWith, err := encode(pWith)
				if err != nil {
					t.Fatalf("%s with submodel: %v", enc, err)
				}
				if !bytes.Equal(bWith, bWithout) {
					t.Errorf("%s: the post-image leaked onto the wire\nwith    %s\nwithout %s", enc, bWith, bWithout)
				}
				if bytes.Contains(bWith, []byte("urn:sem:submodel")) || bytes.Contains(bWith, []byte(`"Other"`)) {
					t.Errorf("%s: wire bytes mention the submodel: %s", enc, bWith)
				}
			}
		})
	}
}

// TestCodecRoundTrip_ElementEventKeepsPostImage: the PostgreSQL outbox stores
// element events with the attached post-image; it must come back intact, for
// the delete too, whose payload stays empty but whose observable perspective
// needs the container after the commit.
func TestCodecRoundTrip_ElementEventKeepsPostImage(t *testing.T) {
	sm, el := postImageFixture(t)
	ts := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	for name, ev := range map[string]*event.SubmodelEvent{
		"created": {Type: event.SmeCreated, Submodel: sm, SubmodelID: sm.ID(), Element: el, ElementIDShortPath: "Temp", Timestamp: ts},
		"deleted": {Type: event.SmeDeleted, Submodel: sm, SubmodelID: sm.ID(), ElementIDShortPath: "Gone",
			ElementKeyType: "Property", Timestamp: ts},
	} {
		t.Run(name, func(t *testing.T) {
			b, err := event.Encode(ev)
			if err != nil {
				t.Fatal(err)
			}
			back, err := event.Decode(b)
			if err != nil {
				t.Fatal(err)
			}
			got := back.(*event.SubmodelEvent)
			if got.Submodel == nil {
				t.Fatal("post-image lost in the outbox round trip")
			}
			want, _ := jsonization.ToJsonable(sm)
			have, _ := jsonization.ToJsonable(got.Submodel)
			if !jsonEqual(t, want, have) {
				t.Fatalf("post-image changed: got %v, want %v", have, want)
			}
			b2, err := event.Encode(got)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(b, b2) {
				t.Fatalf("round trip changed the encoding\n first %s\nsecond %s", b, b2)
			}
		})
	}
}

func jsonEqual(t *testing.T, a, b any) bool {
	t.Helper()
	ja, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	jb, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Equal(ja, jb)
}
