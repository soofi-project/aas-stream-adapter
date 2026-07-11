package route

import (
	"reflect"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

func TestSplitPathSegments(t *testing.T) {
	tests := []struct {
		path string
		want []string
	}{
		{"", nil},
		{"A", []string{"A"}},
		{"A.B.C", []string{"A", "B", "C"}},
		{"A.B[0].C", []string{"A", "B", "[0]", "C"}},
		{"SML_1[0][1]", []string{"SML_1", "[0]", "[1]"}},
	}
	for _, tt := range tests {
		if got := splitPathSegments(tt.path); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("splitPathSegments(%q) = %v, want %v", tt.path, got, tt.want)
		}
	}
}

func TestRelate(t *testing.T) {
	tests := []struct {
		change, observed string
		want             pathRelation
	}{
		{"A.B", "A.B", relExact},
		{"", "", relExact},
		{"A", "A.B", relChangeAbove},
		{"", "A.B", relChangeAbove},
		{"A.B.C", "A.B", relChangeBelow},
		{"A.B", "", relChangeBelow},
		{"X", "A.B", relUnrelated},
		// Segment-aware: "SMC_1" is not an ancestor of "SMC_10.P".
		{"SMC_1", "SMC_10.P", relUnrelated},
		{"SMC_10.P", "SMC_1", relUnrelated},
		// Bracket forms: the list is above its indexed children.
		{"SML_1", "SML_1[0]", relChangeAbove},
		{"SML_1[0]", "SML_1", relChangeBelow},
		{"SML_1[0]", "SML_1[0].P", relChangeAbove},
		{"SML_1[0]", "SML_1[1]", relUnrelated},
	}
	for _, tt := range tests {
		if got := relate(tt.change, tt.observed); got != tt.want {
			t.Errorf("relate(%q, %q) = %v, want %v", tt.change, tt.observed, got, tt.want)
		}
	}
}

func TestRelativePath(t *testing.T) {
	tests := []struct {
		observed, change string
		want             string
		ok               bool
	}{
		{"A.B.C", "A", "B.C", true},
		{"A.B.C", "", "A.B.C", true},
		{"SML_1[0].P", "SML_1", "[0].P", true},
		{"SML_1[0].P", "SML_1[0]", "P", true},
		{"A.B", "A.B", "", false},
		{"A", "X", "", false},
	}
	for _, tt := range tests {
		got, ok := relativePath(tt.observed, tt.change)
		if got != tt.want || ok != tt.ok {
			t.Errorf("relativePath(%q, %q) = (%q, %v), want (%q, %v)",
				tt.observed, tt.change, got, ok, tt.want, tt.ok)
		}
	}
}

// buildProp returns a Property with the given idShort.
func buildProp(id string) *aastypes.Property {
	p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	p.SetIDShort(strptr(id))
	return p
}

// buildSMC returns a SubmodelElementCollection with the given children.
func buildSMC(id string, children ...aastypes.ISubmodelElement) *aastypes.SubmodelElementCollection {
	smc := aastypes.NewSubmodelElementCollection()
	smc.SetIDShort(strptr(id))
	smc.SetValue(children)
	return smc
}

// buildSML returns a SubmodelElementList with the given children.
func buildSML(id string, children ...aastypes.ISubmodelElement) *aastypes.SubmodelElementList {
	sml := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElement)
	sml.SetIDShort(strptr(id))
	sml.SetValue(children)
	return sml
}

func TestFindElementAtPath_NestedSMC(t *testing.T) {
	tree := []aastypes.ISubmodelElement{
		buildSMC("Outer", buildSMC("Inner", buildProp("P"))),
	}
	got := findElementAtPath(tree, "Outer.Inner.P")
	if got == nil || got.IDShort() == nil || *got.IDShort() != "P" {
		t.Fatalf("findElementAtPath(Outer.Inner.P) = %v, want Property P", got)
	}
}

func TestFindElementAtPath_SMLIndex(t *testing.T) {
	tree := []aastypes.ISubmodelElement{
		buildSML("SML_1", buildProp("A"), buildProp("B")),
	}
	got := findElementAtPath(tree, "SML_1[1]")
	if got == nil || got.IDShort() == nil || *got.IDShort() != "B" {
		t.Fatalf("findElementAtPath(SML_1[1]) = %v, want Property B", got)
	}
	if findElementAtPath(tree, "SML_1[2]") != nil {
		t.Error("findElementAtPath(SML_1[2]) found an element, want nil (out of range)")
	}
}

func TestFindElementAtPath_EntityStatements(t *testing.T) {
	entity := aastypes.NewEntity()
	entity.SetIDShort(strptr("E"))
	entityType := aastypes.EntityTypeCoManagedEntity
	entity.SetEntityType(&entityType)
	entity.SetStatements([]aastypes.ISubmodelElement{buildProp("P")})

	got := findElementAtPath([]aastypes.ISubmodelElement{entity}, "E.P")
	if got == nil || got.IDShort() == nil || *got.IDShort() != "P" {
		t.Fatalf("findElementAtPath(E.P) = %v, want Property P", got)
	}
}

func TestFindElementAtPath_MissingSegment(t *testing.T) {
	tree := []aastypes.ISubmodelElement{buildSMC("Outer", buildProp("P"))}
	if got := findElementAtPath(tree, "Outer.Missing"); got != nil {
		t.Errorf("findElementAtPath(Outer.Missing) = %v, want nil", got)
	}
	if got := findElementAtPath(tree, "Nope"); got != nil {
		t.Errorf("findElementAtPath(Nope) = %v, want nil", got)
	}
}

func TestFindElementAtPath_EmptyPath(t *testing.T) {
	tree := []aastypes.ISubmodelElement{buildProp("P")}
	if got := findElementAtPath(tree, ""); got != nil {
		t.Errorf("findElementAtPath(\"\") = %v, want nil", got)
	}
}
