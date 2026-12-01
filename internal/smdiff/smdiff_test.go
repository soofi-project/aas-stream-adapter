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
		if err := patched.SetElement(el); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(taken.elements, patched.elements) {
		t.Fatalf("taken elements %q != patched elements %q", taken.elements, patched.elements)
	}
	if c := Compare(taken, patched); c.ElementsChanged() {
		t.Fatalf("Compare(taken, patched) = %+v, want no element change", c)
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

// A change deep inside a top-level container is reported at that container.
func TestCompare_NestedChangeAtTopLevelElement(t *testing.T) {
	pre := take(t, submodel(collection("SMC", prop("Inner", "x"))))
	post := take(t, submodel(collection("SMC", prop("Inner", "y"))))
	if c := Compare(pre, post); !reflect.DeepEqual(c.Updated, []string{"SMC"}) {
		t.Fatalf("Updated = %v, want [SMC]", c.Updated)
	}
}

func TestSnapshot_SetAndDeleteElement(t *testing.T) {
	s := take(t, submodel(prop("A", "1"), prop("B", "1")))
	if err := s.SetElement(prop("A", "2")); err != nil {
		t.Fatal(err)
	}
	s.DeleteElement("B")
	if c := Compare(take(t, submodel(prop("A", "2"))), s); c.ElementsChanged() {
		t.Fatalf("patched snapshot differs from the patched state: %+v", c)
	}
	if err := s.SetElement(nil); err == nil {
		t.Error("SetElement(nil) succeeded")
	}
	if err := s.SetElement(aastypes.NewProperty(aastypes.DataTypeDefXSDString)); err == nil {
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
}
