//go:build integration

package pgsource

import (
	"context"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// AASd-115 on BaSyx Go 1.1.5: a PUT that changes only the
// semanticIdListElement of a list of BasicEventElements changes the
// semanticId of every item without one, so the commit must be marked as
// changing registrations (the change perspective holds its element events
// until the route index has applied it).
func TestSemanticIDListElementChangeMarksCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "aasd115_marker",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	const smID = "urn:aasd115:marker"
	submodel := func(sem string) map[string]any {
		return map[string]any{
			"modelType": "Submodel", "id": smID, "idShort": "Marker",
			"submodelElements": []any{
				akProp("Temp", "xs:int", "1"),
				map[string]any{
					"modelType": "SubmodelElementList", "idShort": "Hooks",
					"typeValueListElement":  "BasicEventElement",
					"semanticIdListElement": akExt(sem),
					"value": []any{parityBEE("", akModelRef(akKey("Submodel", smID), akKey("Property", "Temp")),
						nil, nil, "t", "output", "on")},
				},
			},
		}
	}
	must(t, st.API.CreateSubmodel(submodel("https://www.AAS.io/Event/update")))
	must(t, st.API.PutSubmodel(smID, submodel("https://www.AAS.io/Event/create")))

	src, err := p.Source("submodel")
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	var got []mirror.StreamItem
	deadline := time.After(60 * time.Second)
	for len(got) < 2 {
		select {
		case it, ok := <-items:
			if !ok {
				t.Fatalf("stream closed after %d items: %v", len(got), p.Err())
			}
			got = append(got, it)
			src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		case <-deadline:
			t.Fatalf("got %d items, want the create and the PUT", len(got))
		}
	}
	put := got[1]
	sme, ok := put.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("PUT item is %T, want a submodel event", put.Event)
	}
	t.Logf("PUT arrived as %v at %q", sme.Type, sme.ElementIDShortPath)
	if !put.ChangesRegistrations {
		t.Errorf("the PUT changing only Hooks' semanticIdListElement is not marked as changing registrations")
	}
}
