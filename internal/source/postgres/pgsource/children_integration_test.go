//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// BaSyx Go stores an Entity's statements and an AnnotatedRelationshipElement's
// annotations as child submodel_element rows, like a collection's members.
// TestAllKindsMatchREST covers their creation. This test covers a change
// inside the statements: it is published as its top-level element, the
// Entity, which must still carry every statement, a BasicEventElement among
// them. A statement-less Entity there would make the bridge replace its
// subtree with the truncated one and drop that BEE from its routing index
// (#234).
//
// The test writes both kinds, then changes a value inside the statements, and
// requires each event to equal BaSyx' REST representation at that commit.
func TestEntityStatementsAndAnnotationsMatchREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "children_replica",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	const smID = "urn:children:sm"
	ref := func(id string) map[string]any {
		return map[string]any{
			"type": "ExternalReference",
			"keys": []any{map[string]any{"type": "GlobalReference", "value": id}},
		}
	}
	must(t, st.API.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "Children",
		"submodelElements": []any{
			map[string]any{
				"modelType": "Entity", "idShort": "Part",
				"entityType": "SelfManagedEntity", "globalAssetId": "urn:asset:part",
				"statements": []any{
					itest.GoProperty("Inside", "a"),
					map[string]any{
						"modelType": "BasicEventElement", "idShort": "OnInside",
						"observed":  ref("urn:children:observed"),
						"direction": "output", "state": "on",
					},
				},
			},
			map[string]any{
				"modelType": "AnnotatedRelationshipElement", "idShort": "Rel",
				"first": ref("urn:children:first"), "second": ref("urn:children:second"),
				"annotations": []any{itest.GoProperty("Note", "n")},
			},
		},
	}))
	first, err := st.API.GetSubmodel(smID)
	must(t, err)

	must(t, st.API.PatchValue(smID, "Part.Inside", "b"))
	second, err := st.API.GetSubmodel(smID)
	must(t, err)

	evs := collect(ctx, t, p, "submodel", 2)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if len(evs) != 2 {
		t.Fatalf("got %d submodel events, want 2", len(evs))
	}
	want := func(raw json.RawMessage) map[string]any {
		var m map[string]any
		must(t, json.Unmarshal(raw, &m))
		return elementsByIDShort(t, m["submodelElements"])
	}
	diff := func(label string, got, want any) {
		if g, w := normalise(t, got), normalise(t, want); !reflect.DeepEqual(g, w) {
			gb, _ := json.MarshalIndent(g, "", " ")
			wb, _ := json.MarshalIndent(w, "", " ")
			t.Errorf("%s differs from REST\nevent:\n%s\nREST:\n%s", label, gb, wb)
		}
	}

	// The create carries the whole submodel.
	created, ok := evs[0].(*event.SubmodelEvent)
	if !ok || created.Submodel == nil {
		t.Fatalf("event 0: got %#v, want a submodel event with a submodel", evs[0])
	}
	sm, err := jsonization.ToJsonable(created.Submodel)
	must(t, err)
	g, w := elementsByIDShort(t, sm["submodelElements"]), want(first)
	diff("created Part", g["Part"], w["Part"])
	diff("created Rel", g["Rel"], w["Rel"])

	// The value change inside the statements is published as its top-level
	// element, the Entity, which must still hold every statement.
	changed, ok := evs[1].(*event.SubmodelEvent)
	if !ok || changed.Element == nil {
		t.Fatalf("event 1: got %#v, want an element event", evs[1])
	}
	if changed.ElementIDShortPath != "Part" {
		t.Errorf("event 1: idShortPath %q, want the top-level element Part", changed.ElementIDShortPath)
	}
	el, err := jsonization.ToJsonable(changed.Element)
	must(t, err)
	diff("changed Part", el, want(second)["Part"])
}

// normalise passes v through one JSON round trip so both sides have the same
// Go types.
func normalise(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	var out any
	must(t, json.Unmarshal(b, &out))
	return out
}

// elementsByIDShort normalises through one JSON round trip and keys a
// submodel's elements by idShort, since REST and the event order them
// differently.
func elementsByIDShort(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	var list []any
	must(t, json.Unmarshal(b, &list))
	out := map[string]any{}
	for _, e := range list {
		out[e.(map[string]any)["idShort"].(string)] = e
	}
	return out
}
