package smdiff

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

func strptr(s string) *string { return &s }

func prop(idShort, value string) aastypes.ISubmodelElement {
	p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	p.SetIDShort(strptr(idShort))
	p.SetValue(strptr(value))
	return p
}

func collection(idShort string, children ...aastypes.ISubmodelElement) aastypes.ISubmodelElement {
	c := aastypes.NewSubmodelElementCollection()
	c.SetIDShort(strptr(idShort))
	c.SetValue(children)
	return c
}

func submodel(elems ...aastypes.ISubmodelElement) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements(elems)
	return sm
}

func withDescription(sm aastypes.ISubmodel, text string) aastypes.ISubmodel {
	sm.SetDescription([]aastypes.ILangStringTextType{aastypes.NewLangStringTextType("en", text)})
	return sm
}

func take(t *testing.T, sm aastypes.ISubmodel) *Snapshot {
	t.Helper()
	s, err := Take(sm)
	if err != nil {
		t.Fatalf("Take: %v", err)
	}
	return s
}

// A submodel whose elements cannot be keyed by idShort is refused, so the
// caller falls back to a whole-submodel event instead of hiding a change.
func TestTake_RefusesUnkeyableSubmodels(t *testing.T) {
	anon := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	cases := map[string]struct {
		sm   aastypes.ISubmodel
		want string
	}{
		"no submodel":        {nil, "no submodel"},
		"nil element":        {submodel(prop("A", "1"), nil), "nil element"},
		"element no idShort": {submodel(prop("A", "1"), anon), "without idShort"},
		"duplicate idShort":  {submodel(prop("A", "1"), prop("A", "2")), "duplicate"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			s, err := Take(tc.sm)
			if err == nil || s != nil {
				t.Fatalf("Take = %v, %v; want an error", s, err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q, want it to mention %q", err, tc.want)
			}
		})
	}
}

// Take splits one jsonization of the whole submodel; each element's bytes
// must equal the element jsonized alone, which SetElement produces. Otherwise
// a patched snapshot would differ from a taken one with the same content.
func TestTake_ElementBytesEqualSetElement(t *testing.T) {
	nested := collection("SMC", prop("Inner", "x"), collection("Deep", prop("Leaf", "y")))
	taken := take(t, submodel(prop("A", "1"), nested))
	patched := take(t, submodel())
	for _, el := range []aastypes.ISubmodelElement{prop("A", "1"), nested} {
		if err := patched.SetElement(*el.IDShort(), el); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(taken.nodes, patched.nodes) || !reflect.DeepEqual(taken.top, patched.top) {
		t.Fatalf("taken nodes %v != patched nodes %v", taken.nodes, patched.nodes)
	}
	if c := Compare(taken, patched); c.ElementsChanged() {
		t.Fatalf("Compare(taken, patched) = %+v, want no element change", c)
	}
	// A nested replacement builds the same nodes as a fresh Take of the
	// patched state.
	deeper := collection("Deep", prop("Leaf", "z"), prop("Added", "a"))
	if err := patched.SetElement("SMC.Deep", deeper); err != nil {
		t.Fatal(err)
	}
	want := take(t, submodel(prop("A", "1"), collection("SMC", prop("Inner", "x"), deeper)))
	if !reflect.DeepEqual(want.nodes, patched.nodes) {
		t.Fatalf("nested SetElement: nodes %v, want %v", patched.nodes, want.nodes)
	}
}

func TestTake_EmptySubmodel(t *testing.T) {
	s := take(t, submodel())
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
}

// The non-element part excludes submodelElements: an element change leaves it
// equal, a description change does not.
func TestCompare_RestIsTheSubmodelWithoutElements(t *testing.T) {
	pre := take(t, submodel(prop("A", "1")))
	if c := Compare(pre, take(t, submodel(prop("A", "2")))); c.RestChanged {
		t.Errorf("element change reported RestChanged: %+v", c)
	}
	c := Compare(pre, take(t, withDescription(submodel(prop("A", "1")), "new")))
	if !c.RestChanged || c.ElementsChanged() {
		t.Errorf("description change = %+v, want RestChanged only", c)
	}
	var m map[string]any
	if err := json.Unmarshal(pre.rest, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["submodelElements"]; ok {
		t.Errorf("rest still holds submodelElements: %s", pre.rest)
	}
}

// Deleted, created and updated are sorted by idShort; unchanged elements are
// in none of them.
func TestCompare_ClassifiesAndSorts(t *testing.T) {
	pre := take(t, submodel(prop("Keep", "k"), prop("Z_Del", "1"), prop("A_Del", "1"), prop("Z_Upd", "1"), prop("A_Upd", "1")))
	post := take(t, submodel(prop("Keep", "k"), prop("Z_New", "1"), prop("A_New", "1"), prop("Z_Upd", "2"), prop("A_Upd", "2")))
	c := Compare(pre, post)
	want := Changes{
		Deleted: []string{"A_Del", "Z_Del"},
		Created: []string{"A_New", "Z_New"},
		Updated: []string{"A_Upd", "Z_Upd"},
	}
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("Compare = %+v, want %+v", c, want)
	}
}

func TestCompare_Identical(t *testing.T) {
	c := Compare(take(t, submodel(prop("A", "1"))), take(t, submodel(prop("A", "1"))))
	if c.ElementsChanged() || c.RestChanged {
		t.Fatalf("Compare of identical submodels = %+v, want no change", c)
	}
}

// A change deep inside a container is reported at the changed leaf only: no
// parent and no unchanged sibling is reported (IDTA full draft, PR 690: a
// modified child does not produce an event for its parent).
func TestCompare_NestedLeafUpdateAtTheLeaf(t *testing.T) {
	pre := take(t, submodel(collection("SMC", prop("Inner", "x"), prop("Sibling", "s"), collection("Deep", prop("Leaf", "1")))))
	post := take(t, submodel(collection("SMC", prop("Inner", "x"), prop("Sibling", "s"), collection("Deep", prop("Leaf", "2")))))
	c := Compare(pre, post)
	want := Changes{Updated: []string{"SMC.Deep.Leaf"}}
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("Compare = %+v, want %+v", c, want)
	}
}

// A container created or deleted with children is one change at the
// container; its children are part of it.
func TestCompare_ContainerCreateAndDeleteCollapse(t *testing.T) {
	empty := take(t, submodel(collection("SMC")))
	full := take(t, submodel(collection("SMC", collection("Sub", prop("A", "1"), prop("B", "2")))))
	if c := Compare(empty, full); !reflect.DeepEqual(c, Changes{Created: []string{"SMC.Sub"}}) {
		t.Errorf("create = %+v, want SMC.Sub created only", c)
	}
	if c := Compare(full, empty); !reflect.DeepEqual(c, Changes{Deleted: []string{"SMC.Sub"}}) {
		t.Errorf("delete = %+v, want SMC.Sub deleted only", c)
	}
	// A child added to an existing container is a create at the child, not
	// an update of the container.
	one := take(t, submodel(collection("SMC", prop("A", "1"))))
	two := take(t, submodel(collection("SMC", prop("A", "1"), prop("B", "2"))))
	if c := Compare(one, two); !reflect.DeepEqual(c, Changes{Created: []string{"SMC.B"}}) {
		t.Errorf("child added = %+v, want SMC.B created only", c)
	}
}

// A container's own attributes are compared without its children: a changed
// description updates the container, and a child change leaves it alone.
func TestCompare_ContainerOwnAttributes(t *testing.T) {
	described := collection("SMC", prop("A", "1"))
	described.SetDescription([]aastypes.ILangStringTextType{aastypes.NewLangStringTextType("en", "new")})
	pre := take(t, submodel(collection("SMC", prop("A", "1"))))
	if c := Compare(pre, take(t, submodel(described))); !reflect.DeepEqual(c, Changes{Updated: []string{"SMC"}}) {
		t.Errorf("description change = %+v, want SMC updated only", c)
	}
	both := collection("SMC", prop("A", "2"))
	both.SetDescription([]aastypes.ILangStringTextType{aastypes.NewLangStringTextType("en", "new")})
	if c := Compare(pre, take(t, submodel(both))); !reflect.DeepEqual(c, Changes{Updated: []string{"SMC", "SMC.A"}}) {
		t.Errorf("description and child change = %+v, want SMC and SMC.A updated", c)
	}
}

// A SubmodelElementList is atomic: a change of one item is an update of the
// list, because items have no idShort and their positions shift.
func TestCompare_ListIsAtomic(t *testing.T) {
	list := func(vals ...string) aastypes.ISubmodelElement {
		l := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsProperty)
		l.SetIDShort(strptr("SML"))
		var items []aastypes.ISubmodelElement
		for _, v := range vals {
			p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
			p.SetValue(strptr(v))
			items = append(items, p)
		}
		l.SetValue(items)
		return l
	}
	pre := take(t, submodel(collection("SMC", list("a", "b"))))
	post := take(t, submodel(collection("SMC", list("a", "c", "d"))))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"SMC.SML"}}) {
		t.Fatalf("Compare = %+v, want SMC.SML updated", c)
	}
	if pre.Has("SMC.SML[0]") || len(pre.nodes) != 2 {
		t.Errorf("list items held as nodes: %v", pre.nodes)
	}
}

// Entity statements are descended like collection children.
func TestCompare_EntityStatementsDescend(t *testing.T) {
	entity := func(v string) aastypes.ISubmodelElement {
		e := aastypes.NewEntity()
		e.SetIDShort(strptr("Ent"))
		et := aastypes.EntityTypeSelfManagedEntity
		e.SetEntityType(&et)
		e.SetGlobalAssetID(strptr("urn:asset:1"))
		e.SetStatements([]aastypes.ISubmodelElement{prop("S", v), prop("T", "t")})
		return e
	}
	c := Compare(take(t, submodel(entity("1"))), take(t, submodel(entity("2"))))
	if !reflect.DeepEqual(c, Changes{Updated: []string{"Ent.S"}}) {
		t.Fatalf("Compare = %+v, want Ent.S updated", c)
	}
}

// An element whose type changes under the same path is deleted and created,
// and the old element's children are part of the delete.
func TestCompare_TypeChangeIsDeleteAndCreate(t *testing.T) {
	pre := take(t, submodel(collection("SMC", collection("X", prop("Child", "1")))))
	post := take(t, submodel(collection("SMC", prop("X", "1"))))
	want := Changes{Deleted: []string{"SMC.X"}, Created: []string{"SMC.X"}}
	if c := Compare(pre, post); !reflect.DeepEqual(c, want) {
		t.Fatalf("Compare = %+v, want %+v", c, want)
	}
}

// A container below the top level whose children cannot be keyed is held as
// one atomic element: a change inside it is an update of that container, and
// the submodel is not refused.
func TestTake_UnkeyableNestedContainerIsAtomic(t *testing.T) {
	pre := take(t, submodel(collection("SMC", prop("A", "1"), prop("A", "2"))))
	post := take(t, submodel(collection("SMC", prop("A", "1"), prop("A", "3"))))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"SMC"}}) {
		t.Fatalf("Compare = %+v, want SMC updated", c)
	}
	// Repaired data: keyable after, atomic before, so it differs as a whole.
	fixed := take(t, submodel(collection("SMC", prop("A", "1"), prop("B", "2"))))
	if c := Compare(pre, fixed); !reflect.DeepEqual(c, Changes{Updated: []string{"SMC"}}) {
		t.Fatalf("Compare(atomic, keyed) = %+v, want SMC updated", c)
	}
}

// Within each category the paths are sorted, so the expansion is
// deterministic whatever the document order.
func TestCompare_NestedOrderIsDeterministic(t *testing.T) {
	pre := take(t, submodel(collection("B", prop("Z", "1"), prop("A", "1")), collection("A", prop("Y", "1"))))
	post := take(t, submodel(collection("A", prop("Y", "2")), collection("B", prop("A", "2"), prop("Z", "2"))))
	if c := Compare(pre, post); !reflect.DeepEqual(c.Updated, []string{"A.Y", "B.A", "B.Z"}) {
		t.Fatalf("Updated = %v, want [A.Y B.A B.Z]", c.Updated)
	}
}

// Element reassembles a container from its nodes, children in document
// order, so a deleted container's prior image is complete.
func TestSnapshot_ElementReassemblesContainer(t *testing.T) {
	smc := collection("SMC", prop("B", "2"), collection("Deep", prop("Leaf", "y")), prop("A", "1"))
	s := take(t, submodel(smc))
	want, _ := jsonization.ToJsonable(smc)
	got, _ := jsonization.ToJsonable(s.Element("SMC"))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Element(SMC) = %v, want %v", got, want)
	}
	if el := s.Element("SMC.Deep.Leaf"); el == nil || *el.IDShort() != "Leaf" {
		t.Errorf("Element(SMC.Deep.Leaf) = %v", el)
	}
}

// Nested patches keep a snapshot equal to a fresh Take of the patched state,
// and a patch the snapshot cannot place is refused without changing it.
func TestSnapshot_NestedSetAndDelete(t *testing.T) {
	s := take(t, submodel(collection("SMC", prop("A", "1"), prop("B", "1"))))
	if err := s.SetElement("SMC.A", prop("A", "2")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetElement("SMC.C", prop("C", "3")); err != nil {
		t.Fatal(err)
	}
	s.DeleteElement("SMC.B")
	want := take(t, submodel(collection("SMC", prop("A", "2"), prop("C", "3"))))
	if c := Compare(want, s); c.ElementsChanged() {
		t.Fatalf("patched snapshot differs: %+v", c)
	}
	if !reflect.DeepEqual(s.nodes["SMC"].children, []string{"A", "C"}) {
		t.Errorf("children = %v, want [A C]", s.nodes["SMC"].children)
	}
	if err := s.SetElement("Missing.X", prop("X", "1")); err == nil {
		t.Error("SetElement under a missing parent succeeded")
	}
	if err := s.SetElement("SMC.A", prop("Other", "1")); err == nil {
		t.Error("SetElement with a mismatched idShort succeeded")
	}
	if c := Compare(want, s); c.ElementsChanged() {
		t.Fatalf("a refused patch changed the snapshot: %+v", c)
	}
	s.DeleteElement("SMC")
	if s.Has("SMC.A") || s.Len() != 0 {
		t.Errorf("deleting a container left nodes: %v top %v", s.nodes, s.top)
	}
}

func TestAncestorKeyTypes(t *testing.T) {
	e := aastypes.NewEntity()
	e.SetIDShort(strptr("Ent"))
	et := aastypes.EntityTypeCoManagedEntity
	e.SetEntityType(&et)
	e.SetStatements([]aastypes.ISubmodelElement{prop("P", "1")})
	sm := submodel(collection("SMC", e))
	want := []string{"SubmodelElementCollection", "Entity"}
	if got := AncestorKeyTypes(sm, "SMC.Ent.P"); !reflect.DeepEqual(got, want) {
		t.Errorf("AncestorKeyTypes(sm) = %v, want %v", got, want)
	}
	if got := take(t, sm).AncestorKeyTypes("SMC.Ent.P"); !reflect.DeepEqual(got, want) {
		t.Errorf("Snapshot.AncestorKeyTypes = %v, want %v", got, want)
	}
	if AncestorKeyTypes(sm, "SMC") != nil || AncestorKeyTypes(sm, "Nope.P") != nil {
		t.Error("AncestorKeyTypes of a top-level or missing path is not nil")
	}
}

func TestSnapshot_SetAndDeleteElement(t *testing.T) {
	s := take(t, submodel(prop("A", "1"), prop("B", "1")))
	if err := s.SetElement("A", prop("A", "2")); err != nil {
		t.Fatal(err)
	}
	s.DeleteElement("B")
	if c := Compare(take(t, submodel(prop("A", "2"))), s); c.ElementsChanged() {
		t.Fatalf("patched snapshot differs from the patched state: %+v", c)
	}
	if err := s.SetElement("A", nil); err == nil {
		t.Error("SetElement(nil) succeeded")
	}
	if err := s.SetElement("A", aastypes.NewProperty(aastypes.DataTypeDefXSDString)); err == nil {
		t.Error("SetElement without idShort succeeded")
	}
}

func TestSnapshot_ElementRoundTrip(t *testing.T) {
	s := take(t, submodel(prop("A", "1")))
	el := s.Element("A")
	if el == nil {
		t.Fatal("Element(A) = nil")
	}
	want, _ := jsonization.ToJsonable(prop("A", "1"))
	got, _ := jsonization.ToJsonable(el)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Element(A) = %v, want %v", got, want)
	}
	if s.Element("missing") != nil {
		t.Error("Element(missing) != nil")
	}
	if !s.Has("A") || s.Has("missing") {
		t.Error("Has disagrees with the held elements")
	}
}

func TestFindElement(t *testing.T) {
	sm := submodel(prop("A", "1"), prop("B", "2"))
	if el := FindElement(sm, "B"); el == nil || *el.IDShort() != "B" {
		t.Fatalf("FindElement(B) = %v", el)
	}
	if FindElement(sm, "C") != nil {
		t.Error("FindElement(C) != nil")
	}
	nested := submodel(collection("SMC", collection("Deep", prop("Leaf", "1"))))
	if el := FindElement(nested, "SMC.Deep.Leaf"); el == nil || *el.IDShort() != "Leaf" {
		t.Fatalf("FindElement(SMC.Deep.Leaf) = %v", el)
	}
	if FindElement(nested, "SMC.Leaf") != nil {
		t.Error("FindElement(SMC.Leaf) != nil")
	}
}

// smcList is a SubmodelElementList of collections, one per item, each holding
// the Property p with the given value.
func smcList(idShort string, vals ...string) aastypes.ISubmodelElement {
	l := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElementCollection)
	l.SetIDShort(strptr(idShort))
	var items []aastypes.ISubmodelElement
	for _, v := range vals {
		c := aastypes.NewSubmodelElementCollection()
		c.SetValue([]aastypes.ISubmodelElement{prop("p", v)})
		items = append(items, c)
	}
	l.SetValue(items)
	return l
}

// A collection inside a list item is part of the atomic list: a change of
// its property, a deleted item and a prepended item that shifts every
// position are each one update of the list, and nothing below the list is
// reported (#333).
func TestCompare_CollectionInsideListIsPartOfTheList(t *testing.T) {
	pre := take(t, submodel(smcList("L", "a", "b")))
	for name, post := range map[string]aastypes.ISubmodel{
		"item property":  submodel(smcList("L", "x", "b")),
		"item deleted":   submodel(smcList("L", "b")),
		"item prepended": submodel(smcList("L", "z", "a", "b")),
		"item appended":  submodel(smcList("L", "a", "b", "c")),
	} {
		if c := Compare(pre, take(t, post)); !reflect.DeepEqual(c, Changes{Updated: []string{"L"}}) {
			t.Errorf("%s: Compare = %+v, want L updated only", name, c)
		}
	}
}

// A list inside a collection is reported at the list, not at the collection
// around it.
func TestCompare_ListInsideCollectionAtTheList(t *testing.T) {
	pre := take(t, submodel(collection("C", prop("x", "1"), smcList("L", "a"))))
	post := take(t, submodel(collection("C", prop("x", "1"), smcList("L", "a", "b"))))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"C.L"}}) {
		t.Fatalf("Compare = %+v, want C.L updated only", c)
	}
}

// An empty collection is created as itself; its first child is later a
// create at the child, not an update of the collection.
func TestCompare_EmptyCollectionThenFirstChild(t *testing.T) {
	none, empty := take(t, submodel()), take(t, submodel(collection("C")))
	if c := Compare(none, empty); !reflect.DeepEqual(c, Changes{Created: []string{"C"}}) {
		t.Errorf("empty collection = %+v, want C created", c)
	}
	first := take(t, submodel(collection("C", prop("x", "1"))))
	if c := Compare(empty, first); !reflect.DeepEqual(c, Changes{Created: []string{"C.x"}}) {
		t.Errorf("first child = %+v, want C.x created only", c)
	}
}

// A collection replaced by a list of the same idShort changes its type: it
// is deleted and created, not updated.
func TestCompare_CollectionReplacedByList(t *testing.T) {
	pre := take(t, submodel(collection("C", prop("p", "1"))))
	post := take(t, submodel(smcList("C", "1")))
	want := Changes{Deleted: []string{"C"}, Created: []string{"C"}}
	if c := Compare(pre, post); !reflect.DeepEqual(c, want) {
		t.Fatalf("Compare = %+v, want %+v", c, want)
	}
}

// A leaf two collection levels deep is typed below both collections.
func TestAncestorKeyTypes_TwoCollections(t *testing.T) {
	sm := submodel(collection("A", collection("B", prop("p", "1"))))
	want := []string{"SubmodelElementCollection", "SubmodelElementCollection"}
	if got := take(t, sm).AncestorKeyTypes("A.B.p"); !reflect.DeepEqual(got, want) {
		t.Errorf("AncestorKeyTypes = %v, want %v", got, want)
	}
	pre := take(t, sm)
	post := take(t, submodel(collection("A", collection("B", prop("p", "2")))))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"A.B.p"}}) {
		t.Errorf("Compare = %+v, want A.B.p updated only", c)
	}
}

// A list compares as a whole, so an unchanged list must give no event. The
// list's bytes are the jsonized element with sorted map keys, which makes
// the comparison independent of key order, including inside list items.
func TestCompare_UnchangedListGivesNoEvent(t *testing.T) {
	sm := func() aastypes.ISubmodel {
		return submodel(collection("C", smcList("L", "a", "b")), smcList("Top", "x"))
	}
	if c := Compare(take(t, sm()), take(t, sm())); c.ElementsChanged() || c.RestChanged {
		t.Fatalf("Compare of identical lists = %+v, want no change", c)
	}
}

// A list is ordered: swapping two items is one update of the list.
func TestCompare_ListReorderIsAnUpdate(t *testing.T) {
	pre := take(t, submodel(smcList("L", "a", "b")))
	post := take(t, submodel(smcList("L", "b", "a")))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"L"}}) {
		t.Fatalf("Compare = %+v, want L updated", c)
	}
}

// A list inside a list item is part of the outer list: a change deep inside
// it is one update of the outer list and nothing below it.
func TestCompare_ListInsideListIsPartOfTheOuterList(t *testing.T) {
	outer := func(v string) aastypes.ISubmodelElement {
		l := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElementList)
		l.SetIDShort(strptr("Outer"))
		inner := smcList("", v)
		inner.(*aastypes.SubmodelElementList).SetIDShort(nil)
		l.SetValue([]aastypes.ISubmodelElement{inner})
		return l
	}
	pre := take(t, submodel(outer("a")))
	post := take(t, submodel(outer("b")))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"Outer"}}) {
		t.Fatalf("Compare = %+v, want Outer updated only", c)
	}
}

// A change of the list's own attributes is an update of the list.
func TestCompare_ListOwnAttributeIsAnUpdate(t *testing.T) {
	pre := take(t, submodel(smcList("L", "a")))
	l := smcList("L", "a")
	l.SetDescription([]aastypes.ILangStringTextType{aastypes.NewLangStringTextType("en", "items")})
	post := take(t, submodel(l))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"L"}}) {
		t.Fatalf("Compare = %+v, want L updated", c)
	}
}

// An emptied list is an update of the list, not a delete: the list itself
// stays.
func TestCompare_ListEmptiedIsAnUpdate(t *testing.T) {
	pre := take(t, submodel(smcList("L", "a")))
	post := take(t, submodel(smcList("L")))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"L"}}) {
		t.Fatalf("Compare = %+v, want L updated", c)
	}
}

// The order of a collection's children is not compared (a collection is
// unordered), but inside a list item it is part of the list's bytes. A
// reordered collection inside a list is therefore an update of the list.
// Pinned so the asymmetry is a known property, not a surprise.
func TestCompare_ChildOrderCountsOnlyInsideAList(t *testing.T) {
	two := func(first, second string) aastypes.ISubmodelElement {
		return collection("C", prop(first, "1"), prop(second, "2"))
	}
	if c := Compare(take(t, submodel(two("x", "y"))), take(t, submodel(collection("C", prop("y", "2"), prop("x", "1"))))); c.ElementsChanged() {
		t.Errorf("reordered collection children = %+v, want no change", c)
	}
	inList := func(c aastypes.ISubmodelElement) aastypes.ISubmodelElement {
		l := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElementCollection)
		l.SetIDShort(strptr("L"))
		c.(*aastypes.SubmodelElementCollection).SetIDShort(nil)
		l.SetValue([]aastypes.ISubmodelElement{c})
		return l
	}
	pre := take(t, submodel(inList(two("x", "y"))))
	post := take(t, submodel(inList(collection("C", prop("y", "2"), prop("x", "1")))))
	if c := Compare(pre, post); !reflect.DeepEqual(c, Changes{Updated: []string{"L"}}) {
		t.Errorf("reordered children inside a list item = %+v, want L updated", c)
	}
}
