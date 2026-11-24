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

// BaSyx Go stores absent optional attributes as {} or [] in some JSONB
// columns (a SubmodelElementList without semanticIdListElement gets {}, an
// element without description gets []), and its REST API omits them. The
// event must equal the REST representation: with {} the engine stopped
// (aas-core rejects an empty Reference), with [] the event violated the AAS
// constraint "not set or at least one item".
func TestEmptyJSONPayloadsMatchREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "emptyjson_replica",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	const smID = "urn:emptyjson:sm"
	must(t, st.API.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "EmptyJSON",
		"submodelElements": []any{
			map[string]any{
				"modelType": "SubmodelElementList", "idShort": "List",
				"typeValueListElement": "SubmodelElementCollection",
				"value": []any{map[string]any{
					"modelType": "SubmodelElementCollection",
					"value":     []any{itest.GoProperty("Inner", "x")},
				}},
			},
			itest.GoProperty("Plain", "y"),
			map[string]any{"modelType": "Entity", "idShort": "Part", "entityType": "SelfManagedEntity", "globalAssetId": "urn:asset:part"},
			map[string]any{"modelType": "ReferenceElement", "idShort": "Ref"},
		},
	}))

	evs := collect(ctx, t, p, "submodel", 1)
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("got %d submodel events, want 1", len(evs))
	}
	ev, ok := evs[0].(*event.SubmodelEvent)
	if !ok || ev.Submodel == nil {
		t.Fatalf("got %T, want a submodel event with a submodel", evs[0])
	}
	got, err := jsonization.ToJsonable(ev.Submodel)
	must(t, err)

	raw, err := st.API.GetSubmodel(smID)
	must(t, err)
	var want map[string]any
	must(t, json.Unmarshal(raw, &want))

	// Compare through one JSON round trip so both sides have the same Go types.
	norm := func(v any) any {
		b, err := json.Marshal(v)
		must(t, err)
		var out any
		must(t, json.Unmarshal(b, &out))
		return out
	}
	// A submodel's elements are unordered (REST sorts them by idShort, the
	// event keeps BaSyx' position order); list items keep their order.
	byIDShort := func(v any) map[string]any {
		out := map[string]any{}
		for _, e := range v.([]any) {
			out[e.(map[string]any)["idShort"].(string)] = e
		}
		return out
	}
	if g, w := byIDShort(norm(got["submodelElements"])), byIDShort(norm(want["submodelElements"])); !reflect.DeepEqual(g, w) {
		gb, _ := json.MarshalIndent(g, "", " ")
		wb, _ := json.MarshalIndent(w, "", " ")
		t.Errorf("event elements differ from REST\nevent:\n%s\nREST:\n%s", gb, wb)
	}
}
