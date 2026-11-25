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
