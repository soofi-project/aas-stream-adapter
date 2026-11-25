package submodel

import (
	"context"
	"errors"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// Attributes BaSyx Go stores and returns but the reconstruction did not read.
// Each was found by comparing events with BaSyx' REST answer; the column or
// row layout follows BaSyx' own read path (basyx-go-components 1.1.5,
// submodel_element_read.go and submodel_element_value_expression.go).

const (
	entityDetail = "FROM entity_element WHERE"
	areDetail    = "FROM annotated_relationship_element WHERE"
)

// Entity statements are child submodel_element rows of the entity, as
// collection members are (BaSyx: getChildElements, setEntityChildren).
func TestEntityStatements(t *testing.T) {
	entity := func(q *pgqtest.Querier) (map[string]any, error) {
		return buildElementMap(context.Background(), q, 7, aastypes.ModelTypeEntity, "ent", "")
	}
	base := append(elementRules(),
		pgqtest.Rule{Match: entityDetail, Rows: [][]any{{int(aastypes.EntityTypeSelfManagedEntity), "urn:asset", nil}}},
		pgqtest.Rule{Match: childElems, Rows: childRow},
	)

	elem, err := entity(withRules(t, base))
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if got, _ := elem["statements"].([]any); len(got) != 1 {
		t.Errorf("statements = %v, want one statement", elem["statements"])
	}

	// No child rows: no statements attribute, not an empty one.
	elem, err = entity(withRules(t, base, pgqtest.Rule{Match: childElems}))
	if err != nil {
		t.Fatalf("no statements: buildElementMap: %v", err)
	}
	if _, ok := elem["statements"]; ok {
		t.Errorf("no statements: statements present: %v", elem["statements"])
	}

	_, err = entity(withRules(t, base, pgqtest.Rule{Match: childElems, Err: errBoom}))
	if !errors.Is(err, errBoom) {
		t.Fatalf("statements query error = %v, want %v", err, errBoom)
	}
}

// AnnotatedRelationshipElement annotations are child submodel_element rows,
// too (BaSyx: getChildElements, setAnnotatedRelationshipChildren).
func TestAnnotatedRelationshipAnnotations(t *testing.T) {
	are := func(q *pgqtest.Querier) (map[string]any, error) {
		return buildElementMap(context.Background(), q, 7, aastypes.ModelTypeAnnotatedRelationshipElement, "are", "")
	}
	ref := `{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:x"}]}`
	base := append(elementRules(),
		pgqtest.Rule{Match: areDetail, Rows: [][]any{{ref, ref}}},
		pgqtest.Rule{Match: childElems, Rows: childRow},
	)

	elem, err := are(withRules(t, base))
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if got, _ := elem["annotations"].([]any); len(got) != 1 {
		t.Errorf("annotations = %v, want one annotation", elem["annotations"])
	}
	if _, ok := elem["first"]; !ok {
		t.Errorf("first missing: %v", elem)
	}

	elem, err = are(withRules(t, base, pgqtest.Rule{Match: childElems}))
	if err != nil {
		t.Fatalf("no annotations: buildElementMap: %v", err)
	}
	if _, ok := elem["annotations"]; ok {
		t.Errorf("no annotations: annotations present: %v", elem["annotations"])
	}

	_, err = are(withRules(t, base, pgqtest.Rule{Match: childElems, Err: errBoom}))
	if !errors.Is(err, errBoom) {
		t.Fatalf("annotations query error = %v, want %v", err, errBoom)
	}
}

// A RelationshipElement has no annotations and reads no child rows.
func TestRelationshipElementReadsNoChildren(t *testing.T) {
	ref := `{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:x"}]}`
	q := withRules(t, append(elementRules(),
		pgqtest.Rule{Match: "FROM relationship_element WHERE", Rows: [][]any{{ref, ref}}}))
	elem, err := buildElementMap(context.Background(), q, 7, aastypes.ModelTypeRelationshipElement, "rel", "")
	if err != nil {
		t.Fatalf("buildElementMap: %v", err)
	}
	if _, ok := elem["annotations"]; ok {
		t.Errorf("relationship element has annotations: %v", elem)
	}
}

// An element's supplementalSemanticIds are in submodel_element_payload, next
// to its description; BaSyx Go writes [] when there are none, which is
// omitted like the other empty payloads.
func TestElementSupplementalSemanticIDs(t *testing.T) {
	supp := `[{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:supp"}]}]`
	for name, c := range map[string]struct {
		payload *string
		want    bool
	}{
		"set":   {&supp, true},
		"empty": {ptr("[]"), false},
		"NULL":  {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			var col any
			if c.payload != nil {
				col = *c.payload
			}
			elem, err := buildCapability(withRules(t, elementRules(),
				pgqtest.Rule{Match: elemPayload, Rows: [][]any{{description, nil, nil, nil, nil, col}}}))
			if err != nil {
				t.Fatalf("buildElementMap: %v", err)
			}
			if _, ok := elem["supplementalSemanticIds"]; ok != c.want {
				t.Errorf("supplementalSemanticIds present = %v, want %v: %v", ok, c.want, elem)
			}
		})
	}
}

func ptr(s string) *string { return &s }
