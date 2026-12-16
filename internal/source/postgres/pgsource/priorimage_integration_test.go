//go:build integration

package pgsource

import (
	"context"
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/route"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

const (
	priorSM   = "urn:prior:sm"
	priorSlot = "prior_slot"
)

// priorImageStreams are the bridge's submodel streams with the prior image:
// the submodel stream and the whole-entity maintainer.
func priorImageStreams() []Stream {
	log := gateLogger()
	d := pgSubmodel.NewDeriver(false, log)
	d.AttachPriorImage = true
	return []Stream{
		{Name: "submodel", SourceName: pgSubmodel.SourceName, Deriver: d, ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables},
		{Name: "maintainer", SourceName: pgSubmodel.SourceName + "-maintainer",
			Deriver: pgSubmodel.NewDeriver(true, log), ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables},
	}
}

// state renders a submodel as its idShort and its top-level elements.
func state(t *testing.T, sm aastypes.ISubmodel) string {
	t.Helper()
	if sm == nil {
		return "<nil>"
	}
	return deref(sm.IDShort()) + ": " + postImage(t, sm)
}

// TestPriorImagePerCommit: two submodel PUTs, both committed before the
// engine starts, so one batch carries them. Each changes the submodel's
// idShort and the property top: BaSyx Go 1.1.5 writes the submodel row only
// when the submodel itself changes (a PUT that changes elements alone
// arrives as element events), so a whole-submodel SmUpdated on PostgreSQL is
// always a change of the submodel, often together with its elements.
//
// Each SmUpdated of the submodel stream carries the state before its own
// commit as PriorSubmodel and the state after it as Submodel; the maintainer
// stream, which shares the commit's post-image memo, still sees the post
// states. A bridge router with no snapshot held then breaks the second PUT
// down as MongoDB does: an element event for top, then the SmUpdated for the
// rename. The observer of the untouched collection gets no event, and the
// rename reaches only the observer of the whole submodel.
func TestPriorImagePerCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	api := st.API
	must(t, api.CreateSubmodel(itest.GoSubmodelWithCollection(priorSM, "Coll", "a1", "b1")))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: priorSlot,
		Streams: priorImageStreams(), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	// Both PUTs rename the submodel and change top.
	put1 := itest.GoSubmodelWithCollection(priorSM, "Coll", "a1", "b1")
	put1["idShort"] = "renamed"
	put1["submodelElements"] = []any{itest.GoCollection("Coll", "a1", "b1"), itest.GoProperty("top", "t1")}
	put2 := itest.GoSubmodelWithCollection(priorSM, "Coll", "a1", "b1")
	put2["idShort"] = "renamed2"
	put2["submodelElements"] = []any{itest.GoCollection("Coll", "a1", "b1"), itest.GoProperty("top", "t2")}
	must(t, api.PutSubmodel(priorSM, put1))
	must(t, api.PutSubmodel(priorSM, put2))

	evs := collect(ctx, t, p, "submodel", 2)
	t.Logf("submodel stream: %v", describeAll(t, evs))
	if len(evs) != 2 {
		t.Fatalf("submodel stream: %d events, want 2: %v", len(evs), describeAll(t, evs))
	}
	type images struct{ prior, post string }
	var got []images
	for _, e := range evs {
		ev := e.(*event.SubmodelEvent)
		if ev.Type != event.SmUpdated {
			t.Fatalf("%s: want SM_UPDATED for a submodel PUT", describe(t, ev))
		}
		got = append(got, images{state(t, ev.PriorSubmodel), state(t, ev.Submodel)})
	}
	want := []images{
		{"itestSubmodel: Coll[a1=v-a1,b1=v-b1] top=t0", "renamed: Coll[a1=v-a1,b1=v-b1] top=t1"},
		{"renamed: Coll[a1=v-a1,b1=v-b1] top=t1", "renamed2: Coll[a1=v-a1,b1=v-b1] top=t2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("prior/post images:\n got %+v\nwant %+v", got, want)
	}

	maint := collect(ctx, t, p, "maintainer", 2)
	var maintStates []string
	for _, e := range maint {
		ev := e.(*event.SubmodelEvent)
		maintStates = append(maintStates, state(t, ev.Submodel))
		if ev.PriorSubmodel != nil {
			t.Errorf("maintainer event carries a prior image")
		}
	}
	if wantMaint := []string{want[0].post, want[1].post}; !reflect.DeepEqual(maintStates, wantMaint) {
		t.Fatalf("maintainer post-images = %v, want %v", maintStates, wantMaint)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}

	// A freshly started bridge router: no snapshot held.
	reg := func(path, topic string) scanner.DiscoveredEventElement {
		kind := "SubmodelElement"
		if path == "" {
			kind = "Submodel"
		}
		return scanner.DiscoveredEventElement{SubmodelID: priorSM, ObservedTargetID: priorSM,
			ObservedIDShortPath: path, ObservedKind: kind, MessageTopic: topic}
	}
	ix := route.NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		reg("", "submodel-observer"), reg("top", "top-observer"), reg("Coll", "untouched-observer"),
	})
	r := &route.BasicEventElementRouter{Index: ix}
	out, err := r.Route(ctx, evs[1])
	must(t, err)
	var delivered []string
	for _, o := range out {
		line := o.Topic + ":" + o.Event.ChangeType()
		if sme, ok := o.Event.(*event.SubmodelEvent); ok && sme.ElementIDShortPath != "" {
			line += ":" + sme.ElementIDShortPath
		}
		delivered = append(delivered, line)
	}
	wantDelivered := []string{
		"submodel-observer:SME_UPDATED:top", "top-observer:SME_UPDATED:top",
		// The rename changed only the submodel's own attributes, the element
		// change having been broken down above: it reaches only the observer
		// of the whole submodel, after the element events. The observers of
		// top and of the untouched collection get no submodel update.
		"submodel-observer:SM_UPDATED",
	}
	if !reflect.DeepEqual(delivered, wantDelivered) {
		t.Fatalf("router delivered %v, want %v", delivered, wantDelivered)
	}
}

// TestPriorImageOnDelete: deleting a submodel whose BasicEventElement
// observes one of its own elements yields, on the bridge's submodel stream, a
// SmDeleted with an id-only Submodel and the pre-commit state, BEE included,
// as PriorSubmodel. A bridge router whose index no longer holds the BEE (the
// maintainer removed it) still routes the delete, once, to the BEE's topic.
func TestPriorImageOnDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	api := st.API
	const delSM = "urn:prior:deleted"
	sm := itest.GoSubmodelWithCollection(delSM, "Coll", "a1")
	sm["submodelElements"] = []any{
		itest.GoProperty("top", "t0"),
		map[string]any{
			"modelType": "BasicEventElement", "idShort": "EvtTop",
			"direction": "output", "state": "on", "messageTopic": "deleted-observer",
			"observed": map[string]any{"type": "ModelReference", "keys": []any{
				map[string]any{"type": "Submodel", "value": delSM},
				map[string]any{"type": "Property", "value": "top"},
			}},
		},
	}
	must(t, api.CreateSubmodel(sm))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: priorSlot,
		Streams: priorImageStreams(), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)
	must(t, api.DeleteSubmodel(delSM))

	evs := collect(ctx, t, p, "submodel", 1)
	if len(evs) != 1 {
		t.Fatalf("submodel stream: %d events, want 1: %v", len(evs), describeAll(t, evs))
	}
	ev := evs[0].(*event.SubmodelEvent)
	if ev.Type != event.SmDeleted {
		t.Fatalf("%s: want SM_DELETED", describe(t, ev))
	}
	if ev.Submodel == nil || ev.Submodel.ID() != delSM || len(ev.Submodel.SubmodelElements()) != 0 {
		t.Errorf("Submodel = %s, want id-only %s", state(t, ev.Submodel), delSM)
	}
	bees := route.DiscoverFromSubmodel(ev.PriorSubmodel)
	if len(bees) != 1 || bees[0].MessageTopic != "deleted-observer" || bees[0].ObservedIDShortPath != "top" {
		t.Fatalf("PriorSubmodel BEEs = %+v, want EvtTop observing top", bees)
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}

	r := &route.BasicEventElementRouter{Index: route.NewIndex()}
	out, err := r.Route(ctx, ev)
	must(t, err)
	if len(out) != 1 || out[0].Topic != "deleted-observer" {
		t.Fatalf("routed %+v, want one delete to deleted-observer", out)
	}
}
