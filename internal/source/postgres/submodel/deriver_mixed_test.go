package submodel

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// mixedStates: submodel A (surrogate 1) and B (surrogate 2), each with one
// top-level property, 10 in A and 20 in B, before and after the commit.
func mixedStates() (pre, post *fakeState) {
	pre, post = newState("pre"), newState("post")
	for _, s := range []*fakeState{pre, post} {
		s.idents["1"], s.idents["2"] = "urn:a", "urn:b"
		s.owners["10"] = [2]string{"urn:a", "10"}
		s.owners["20"] = [2]string{"urn:b", "20"}
		s.smSurrogates = map[string]string{"10": "1", "20": "2"}
		s.paths["10"], s.paths["20"] = "PA", "PB"
	}
	post.sms["urn:a"], post.sms["urn:b"] = aastypes.NewSubmodel("urn:a"), aastypes.NewSubmodel("urn:b")
	post.elems["20"] = prop("PB")
	return pre, post
}

// A commit on A's row and on an element of A alone stays one submodel-level
// event and the plain submodel derivation, with one owner query at most.
func TestResolveSubmodelCommitWithOwnElements(t *testing.T) {
	pre, post := mixedStates()
	changes := []cdc.Change{
		smRow(cdc.Update, "1", "urn:a"),
		change("property_element", cdc.Update, "id", "10"),
		smeTuple(cdc.Insert, "11", "1", "", "New"),
	}
	evs := mustDerive(t, false, pre, post, changes...)
	if len(evs) != 1 || evs[0].Type != event.SmUpdated || evs[0].Submodel.ID() != "urn:a" {
		t.Fatalf("events = %+v, want SmUpdated(urn:a) alone", evs)
	}
	queries := 0
	for _, r := range pre.reads {
		if len(r) > 10 && r[:10] == "surrogates" {
			queries++
		}
	}
	if queries != 1 {
		t.Errorf("owner queries = %d (%v), want 1", queries, pre.reads)
	}

	d := NewDeriver(false, nil)
	d.reader = newDeriverReader(pre)
	dv, err := d.Resolve(t.Context(), preQ, groupOf(changes...))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := dv.(*submodelDerivation); !ok {
		t.Errorf("derivation is %T, want *submodelDerivation", dv)
	}
}

// A commit on A's row and a value-only change of B's element: B gets its
// element event after A's submodel event. Its owner comes from the replica.
func TestResolveMixedCommitValueOnly(t *testing.T) {
	pre, post := mixedStates()
	evs := mustDerive(t, false, pre, post,
		smRow(cdc.Update, "1", "urn:a"),
		change("property_element", cdc.Update, "id", "20"),
	)
	if len(evs) != 2 {
		t.Fatalf("events = %+v, want SmUpdated(urn:a), SmeUpdated(urn:b)", evs)
	}
	if evs[0].Type != event.SmUpdated || evs[0].Submodel.ID() != "urn:a" {
		t.Errorf("first event = %+v, want SmUpdated(urn:a)", evs[0])
	}
	if evs[1].Type != event.SmeUpdated || evs[1].SubmodelID != "urn:b" || evs[1].ElementIDShortPath != "PB" {
		t.Errorf("second event = %+v, want SmeUpdated(urn:b, PB)", evs[1])
	}
}

// The same with B's change carried by its own submodel_element tuple.
func TestResolveMixedCommitElementTuple(t *testing.T) {
	pre, post := mixedStates()
	post.elems["21"] = prop("NewB")
	evs := mustDerive(t, false, pre, post,
		smRow(cdc.Update, "1", "urn:a"),
		smeTuple(cdc.Insert, "21", "2", "", "NewB"),
	)
	if len(evs) != 2 || evs[1].Type != event.SmeCreated || evs[1].SubmodelID != "urn:b" || evs[1].ElementIDShortPath != "NewB" {
		t.Fatalf("events = %+v, want SmUpdated(urn:a), SmeCreated(urn:b, NewB)", evs)
	}
}

// The maintainer stream gets the whole submodel of both.
func TestResolveMixedCommitWholeEntity(t *testing.T) {
	pre, post := mixedStates()
	evs := mustDerive(t, true, pre, post,
		smRow(cdc.Update, "1", "urn:a"),
		change("property_element", cdc.Update, "id", "20"),
	)
	if len(evs) != 2 || evs[0].Submodel.ID() != "urn:a" || evs[1].Type != event.SmUpdated || evs[1].Submodel.ID() != "urn:b" {
		t.Fatalf("events = %+v, want SmUpdated(urn:a), SmUpdated(urn:b)", evs)
	}
}

// A change whose element is in neither the commit's tuples nor the replica
// before it is resolved after the apply; if it lands in A, A's submodel
// event already carries it.
func TestResolveMixedCommitDeferredIntoWrittenSubmodel(t *testing.T) {
	pre, post := mixedStates()
	post.owners["12"] = [2]string{"urn:a", "12"}
	evs := mustDerive(t, false, pre, post,
		smRow(cdc.Update, "1", "urn:a"),
		change("property_element", cdc.Update, "id", "12"),
	)
	if len(evs) != 1 || evs[0].Submodel.ID() != "urn:a" {
		t.Fatalf("events = %+v, want SmUpdated(urn:a) alone", evs)
	}
}

// A BasicEventElement written into B marks the commit, so the route gate
// holds B's element event until the maintainer applied it.
func TestResolveMixedCommitMarksRegistrationChange(t *testing.T) {
	pre, _ := mixedStates()
	d := NewDeriver(false, nil)
	d.reader = newDeriverReader(pre)
	bee := beeTuple(cdc.Insert, "22")
	bee.Columns["submodel_id"] = []byte("2")
	dv, err := d.Resolve(t.Context(), preQ, groupOf(smRow(cdc.Update, "1", "urn:a"), bee))
	if err != nil {
		t.Fatal(err)
	}
	rc, ok := dv.(replica.RegistrationChanger)
	if !ok || !rc.ChangesRegistrations() {
		t.Fatalf("derivation %T: RegistrationChanger %v, want marked", dv, ok)
	}
}

// newDeriverReader returns a reader seam that answers every state with s;
// for tests that only Resolve.
func newDeriverReader(s *fakeState) func(pgq.Querier) stateReader {
	return func(pgq.Querier) stateReader { return s }
}

// groupOf builds a TxGroup of changes, as the processor does.
func groupOf(changes ...cdc.Change) cdc.TxGroup {
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	return tg
}

// A PUT that re-creates A's row under a new surrogate, with A's elements
// deleted under the old one and inserted under the new one, plus a value
// change of B: A's elements stay part of A's submodel event, only B's change
// becomes an element event.
func TestResolveMixedCommitPutWithNewSurrogate(t *testing.T) {
	pre, post := mixedStates()
	post.idents["3"] = "urn:a"
	evs := mustDerive(t, false, pre, post,
		smRow(cdc.Delete, "1", "urn:a"),
		smeTuple(cdc.Delete, "10", "1", "", "PA"),
		change("property_element", cdc.Delete, "id", "10"),
		smRow(cdc.Insert, "3", "urn:a"),
		smeTuple(cdc.Insert, "13", "3", "", "PA"),
		change("property_element", cdc.Insert, "id", "13"),
		change("property_element", cdc.Update, "id", "20"),
	)
	if len(evs) != 2 || evs[0].Type != event.SmUpdated || evs[0].Submodel.ID() != "urn:a" ||
		evs[1].Type != event.SmeUpdated || evs[1].SubmodelID != "urn:b" {
		t.Fatalf("events = %+v, want SmUpdated(urn:a), SmeUpdated(urn:b)", evs)
	}
}

// A submodel delete cascades to its elements and their detail rows; none of
// them is an element event of its own next to B's change.
func TestResolveMixedCommitSubmodelDelete(t *testing.T) {
	pre, post := mixedStates()
	evs := mustDerive(t, false, pre, post,
		smRow(cdc.Delete, "1", "urn:a"),
		smeTuple(cdc.Delete, "10", "1", "", "PA"),
		change("property_element", cdc.Delete, "id", "10"),
		change("property_element", cdc.Update, "id", "20"),
	)
	if len(evs) != 2 || evs[0].Type != event.SmDeleted || evs[0].Submodel.ID() != "urn:a" ||
		evs[1].Type != event.SmeUpdated || evs[1].SubmodelID != "urn:b" {
		t.Fatalf("events = %+v, want SmDeleted(urn:a), SmeUpdated(urn:b)", evs)
	}
}
