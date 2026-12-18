package submodel

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// beeJSON is a BasicEventElement observing the submodel's element observed,
// publishing to topic.
func beeJSON(idShort, observed, topic string) string {
	return `{"modelType": "BasicEventElement", "idShort": "` + idShort + `",
		"observed": {"type": "ModelReference", "keys": [
			{"type": "Submodel", "value": "https://example.com/sm/submodel-1"},
			{"type": "Property", "value": "` + observed + `"}]},
		"direction": "output", "state": "on", "messageTopic": "` + topic + `"}`
}

// smcJSON is a collection holding the given elements.
func smcJSON(idShort string, elements ...string) string {
	value := ""
	for i, e := range elements {
		if i > 0 {
			value += ","
		}
		value += e
	}
	return `{"modelType": "SubmodelElementCollection", "idShort": "` + idShort + `", "value": [` + value + `]}`
}

// mapMarked maps an update from pre to post and returns its events, whether it
// changes registrations, and the stream items the adapter builds from them.
func mapMarked(t *testing.T, pre, post string) ([]*event.SubmodelEvent, bool, []mirror.StreamItem) {
	t.Helper()
	ce, err := cdc.DecodeChangeEvent(mustBSONMarshal(makeUpdateEventWithPreImage(pre, post, time.Now())))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	evs, changed, err := mapDecodedChangeEvents(ce, nil, mapOptions{})
	if err != nil {
		t.Fatalf("map: %v", err)
	}
	out := make([]*event.SubmodelEvent, len(evs))
	for i, ev := range evs {
		out[i] = ev.(*event.SubmodelEvent)
	}
	return out, changed, cdc.ChangeItems(evs, mirror.Checkpoint("tok-2"), mirror.Checkpoint("tok-1"), "7_1", changed)
}

// One write adds a BasicEventElement to the existing container
// Z_Events and changes A_Temp, which it observes. The diff reports the new
// BasicEventElement at its own nested path (a create, so it comes before the
// update of A_Temp), the whole commit is marked, and every item carries the
// mark, the update included.
func TestRegistrationsChanged_BEEAddedToContainerWithSiblingChange(t *testing.T) {
	pre := submodelWithElements(propJSON("A_Temp", "20") + "," + smcJSON("Z_Events", propJSON("Note", "x")))
	post := submodelWithElements(propJSON("A_Temp", "21") + "," + smcJSON("Z_Events", propJSON("Note", "x"), beeJSON("Evt", "A_Temp", "t")))
	evs, changed, items := mapMarked(t, pre, post)
	if len(evs) != 2 || evs[0].ElementIDShortPath != "Z_Events.Evt" || evs[0].Type != event.SmeCreated ||
		evs[1].ElementIDShortPath != "A_Temp" || evs[1].Type != event.SmeUpdated {
		t.Fatalf("events = %v, want Z_Events.Evt created then A_Temp updated", evs)
	}
	if !changed {
		t.Fatal("commit adding a BasicEventElement not marked")
	}
	for i, it := range items {
		if !it.ChangesRegistrations {
			t.Errorf("item %d not marked", i)
		}
	}
}

// A write next to a BasicEventElement, in the same container, does not change
// registrations and is not marked; neither is a plain property write.
func TestRegistrationsChanged_OrdinaryWritesNotMarked(t *testing.T) {
	cases := map[string][2]string{
		"sibling in container": {
			submodelWithElements(smcJSON("Events", propJSON("Note", "x"), beeJSON("Evt", "Temp", "t"))),
			submodelWithElements(smcJSON("Events", propJSON("Note", "y"), beeJSON("Evt", "Temp", "t"))),
		},
		"plain property": {
			submodelWithElements(propJSON("Temp", "20") + "," + beeJSON("Evt", "Temp", "t")),
			submodelWithElements(propJSON("Temp", "21") + "," + beeJSON("Evt", "Temp", "t")),
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			evs, changed, items := mapMarked(t, c[0], c[1])
			if len(evs) == 0 {
				t.Fatal("no events")
			}
			if changed || items[0].ChangesRegistrations {
				t.Errorf("ordinary write marked as changing registrations")
			}
		})
	}
}

// Removing or changing a BasicEventElement, also a top-level one, is marked.
func TestRegistrationsChanged_BEERemovedOrChanged(t *testing.T) {
	cases := map[string][2]string{
		"top-level added": {
			submodelWithElements(propJSON("Temp", "20")),
			submodelWithElements(propJSON("Temp", "20") + "," + beeJSON("Evt", "Temp", "t")),
		},
		"removed from container": {
			submodelWithElements(smcJSON("Events", beeJSON("Evt", "Temp", "t"))),
			submodelWithElements(smcJSON("Events")),
		},
		"container with BEE deleted": {
			submodelWithElements(propJSON("Temp", "20") + "," + smcJSON("Events", beeJSON("Evt", "Temp", "t"))),
			submodelWithElements(propJSON("Temp", "20")),
		},
		"topic changed": {
			submodelWithElements(beeJSON("Evt", "Temp", "t1")),
			submodelWithElements(beeJSON("Evt", "Temp", "t2")),
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if _, changed, _ := mapMarked(t, c[0], c[1]); !changed {
				t.Errorf("not marked")
			}
		})
	}
}

// Whole-submodel mappings are never marked: the route barrier holds them
// anyway.
func TestRegistrationsChanged_WholeSubmodelEventsNotMarked(t *testing.T) {
	post := submodelWithElements(beeJSON("Evt", "Temp", "t"))
	insert := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(post))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
	}
	ce, err := cdc.DecodeChangeEvent(mustBSONMarshal(insert))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	evs, changed, err := mapDecodedChangeEvents(ce, nil, mapOptions{})
	if err != nil || len(evs) != 1 {
		t.Fatalf("map = %v, %v", evs, err)
	}
	if changed {
		t.Errorf("SmCreated marked")
	}
}

// smlJSON is a list of BasicEventElements (list children have no idShort,
// AASd-120).
func smlJSON(idShort string, elements ...string) string {
	value := ""
	for i, e := range elements {
		if i > 0 {
			value += ","
		}
		value += e
	}
	return `{"modelType": "SubmodelElementList", "idShort": "` + idShort + `", "typeValueListElement": "BasicEventElement", "value": [` + value + `]}`
}

// listBEE is a BasicEventElement as a list child, without idShort.
func listBEE(observed, topic string) string {
	return `{"modelType": "BasicEventElement",
		"observed": {"type": "ModelReference", "keys": [
			{"type": "Submodel", "value": "https://example.com/sm/submodel-1"},
			{"type": "Property", "value": "` + observed + `"}]},
		"direction": "output", "state": "on", "messageTopic": "` + topic + `"}`
}

// BasicEventElements in a list are told apart by position: changing the
// first of two, or inserting one before another, is marked. A list is also a
// collection structurally, so the walk must take it as a list.
func TestRegistrationsChanged_ListOfBEEs(t *testing.T) {
	cases := map[string][2]string{
		"first of two changed": {
			submodelWithElements(smlJSON("Events", listBEE("A", "t1"), listBEE("B", "t2"))),
			submodelWithElements(smlJSON("Events", listBEE("A", "t9"), listBEE("B", "t2"))),
		},
		"one inserted before": {
			submodelWithElements(smlJSON("Events", listBEE("B", "t2"))),
			submodelWithElements(smlJSON("Events", listBEE("A", "t1"), listBEE("B", "t2"))),
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			evs, changed, _ := mapMarked(t, c[0], c[1])
			if len(evs) == 0 {
				t.Fatal("no events: the fixture did not decode")
			}
			if !changed {
				t.Errorf("not marked")
			}
		})
	}
}

// A container that changes type under the same idShort (collection to
// entity) changes the registration's element keys, so it is marked.
func TestRegistrationsChanged_ContainerTypeChanged(t *testing.T) {
	pre := submodelWithElements(smcJSON("Events", beeJSON("Evt", "Temp", "t")))
	post := submodelWithElements(`{"modelType": "Entity", "idShort": "Events", "entityType": "CoManagedEntity", "statements": [` + beeJSON("Evt", "Temp", "t") + `]}`)
	evs, changed, _ := mapMarked(t, pre, post)
	if len(evs) == 0 {
		t.Fatal("no events: the fixture did not decode")
	}
	if !changed {
		t.Errorf("not marked")
	}
}

// AASd-115: an item without a semanticId of its own has the list's
// semanticIdListElement, so changing only that changes the registration
// and the commit is marked.
func TestRegistrationsChanged_SemanticIDListElementOfBEEList(t *testing.T) {
	withSem := func(iri string) string {
		l := smlJSON("Events", listBEE("A", "t1"))
		return l[:len(l)-1] + `, "semanticIdListElement": {"type": "ExternalReference", "keys": [{"type": "GlobalReference", "value": "` + iri + `"}]}}`
	}
	evs, changed, _ := mapMarked(t,
		submodelWithElements(withSem("https://www.AAS.io/Event/update")),
		submodelWithElements(withSem("https://www.AAS.io/Event/create")))
	if len(evs) == 0 {
		t.Fatal("no events: the fixture did not decode")
	}
	if !changed {
		t.Errorf("not marked")
	}
}
