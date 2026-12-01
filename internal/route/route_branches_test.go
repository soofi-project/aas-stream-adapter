package route

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// The observable perspective extracts an observed container from a
// post-image by path, so the walk must reach every container kind: entity
// statements, annotations of an annotated relationship, list positions; and
// it must stop on a position into a non-list, a gap in a list, or a leaf.
func TestFindElementAtPath_ContainerKinds(t *testing.T) {
	ent := aastypes.NewEntity()
	ent.SetIDShort(strptr("Ent"))
	ent.SetStatements([]aastypes.ISubmodelElement{buildProp("S")})

	rel := aastypes.NewAnnotatedRelationshipElement()
	rel.SetIDShort(strptr("Rel"))
	note := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	note.SetIDShort(strptr("Note"))
	rel.SetAnnotations([]aastypes.IDataElement{note})

	list := buildSML("List", buildProp("L0"))
	tree := []aastypes.ISubmodelElement{nil, ent, rel, list, buildProp("Leaf")}

	for path, want := range map[string]string{
		"Ent.S":       "S",
		"Rel.Note":    "Note",
		"List[0]":     "L0",
		"Ent[0]":      "",
		"List[1]":     "",
		"List[x]":     "",
		"Leaf.Child":  "",
		"Missing":     "",
		"Ent.Missing": "",
	} {
		got := findElementAtPath(tree, path)
		switch {
		case want == "" && got != nil:
			t.Errorf("%s: got %v, want nil", path, *got.IDShort())
		case want != "" && (got == nil || *got.IDShort() != want):
			t.Errorf("%s: got %v, want %s", path, got, want)
		}
	}
}

// submodelEventID names the submodel only for whole-submodel lifecycle
// events: element events (which in the observable perspective carry a
// post-image) and other entities are not the maintainer's concern.
func TestSubmodelEventID(t *testing.T) {
	sm := aastypes.NewSubmodel("urn:sm:1")
	for _, c := range []struct {
		ev   event.Event
		want string
	}{
		{&event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm}, "urn:sm:1"},
		{&event.SubmodelEvent{Type: event.SmeUpdated, Submodel: sm, SubmodelID: "urn:sm:1"}, ""},
		{&event.SubmodelEvent{Type: event.SmUpdated}, ""},
		{&event.AasEvent{Type: event.AasUpdated}, ""},
		{(*event.SubmodelEvent)(nil), ""},
	} {
		if got := submodelEventID(c.ev); got != c.want {
			t.Errorf("submodelEventID(%#v) = %q, want %q", c.ev, got, c.want)
		}
	}
}

// A scanner may hand back its token already as a checkpoint.
func TestCheckpointFromToken_Checkpoint(t *testing.T) {
	cp, err := checkpointFromToken(mirror.Checkpoint("tok"))
	if err != nil || string(cp) != "tok" {
		t.Fatalf("checkpointFromToken(Checkpoint) = %q, %v; want tok, nil", cp, err)
	}
	if _, err := checkpointFromToken(mirror.Checkpoint(nil)); err == nil {
		t.Fatal("an empty Checkpoint must be refused")
	}
}

// Registrations to one topic order by broker before BEE path.
func TestSortRegistrations_BrokerBeforePath(t *testing.T) {
	regs := []scanner.DiscoveredEventElement{
		{MessageTopic: "t", MessageBroker: "b", EventElementIDShortPath: "A"},
		{MessageTopic: "t", MessageBroker: "a", EventElementIDShortPath: "Z"},
	}
	sortRegistrations(regs)
	if regs[0].MessageBroker != "a" {
		t.Fatalf("order = %v, want broker a first", regs)
	}
}

// An update with a nil element cannot be keyed: SME expansion declines
// instead of panicking in the SDK's jsonization, and the router falls back to
// routing the SmUpdated at submodel level.
func TestExpand_NilElementFallsBackToSubmodelLevel(t *testing.T) {
	old := aastypes.NewSubmodel("urn:sm:1")
	old.SetSubmodelElements([]aastypes.ISubmodelElement{valuedProp("P", "1")})
	upd := aastypes.NewSubmodel("urn:sm:1")
	upd.SetSubmodelElements([]aastypes.ISubmodelElement{nil, valuedProp("P", "2")})
	updEvent := &event.SubmodelEvent{Type: event.SmUpdated, Submodel: upd, Timestamp: time.Now()}

	var d snapshotDiffer
	d.observe(&event.SubmodelEvent{Type: event.SmCreated, Submodel: old}, "urn:sm:1", true)
	if x := d.expand(updEvent, "urn:sm:1", true); x != nil {
		t.Fatalf("expand = %+v, want nil for an update with a nil element", x)
	}

	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "P", "p-observer"))}
	routeAll(t, r, &event.SubmodelEvent{Type: event.SmCreated, Submodel: old, Timestamp: time.Now()})
	out := routeDests(t, r, updEvent)
	if len(out) != 1 || out[0].Event.ChangeType() != event.SmUpdated.String() {
		t.Fatalf("delivered %v, want one submodel-level SmUpdated", routedTopics(out))
	}
}
