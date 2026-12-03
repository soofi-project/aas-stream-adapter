package submodel

import (
	"context"
	"strings"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// An integer enum column holding a value the SDK does not know stops the
// derivation. BaSyx Go only writes these integers from parsed SDK objects, so
// an unknown value means hand-edited data or SDKs whose enums differ. Before,
// each mapper fell back to a valid-looking literal (Instance, xs:string,
// GlobalReference, ...) and the adapter published a wrong entity.

const unknownEnum = 99

func wantUnknownEnum(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want it to contain %q", err, want)
	}
}

func TestUnknownEnumInSubmodelIsAnError(t *testing.T) {
	for name, tc := range map[string]struct {
		rule pgqtest.Rule
		want string
	}{
		"ModellingKind": {
			pgqtest.Rule{Match: smCore, Rows: [][]any{{int64(1), "sm", nil, unknownEnum, nil, nil, nil, nil, nil, nil, nil}}},
			"unknown ModellingKind value 99",
		},
		"ReferenceTypes": {
			pgqtest.Rule{Match: smSemRef, Rows: [][]any{{nil, unknownEnum}}},
			"unknown ReferenceTypes value 99",
		},
		"KeyTypes": {
			pgqtest.Rule{Match: smSemKeys, Rows: [][]any{{unknownEnum, "urn:x"}}},
			"unknown KeyTypes value 99",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleSM(withRules(t, submodelRules(), tc.rule))
			wantUnknownEnum(t, err, tc.want)
		})
	}
}

func TestUnknownEnumInElementSemanticIDIsAnError(t *testing.T) {
	for name, tc := range map[string]struct {
		rule pgqtest.Rule
		want string
	}{
		"ReferenceTypes": {pgqtest.Rule{Match: elemSemRef, Rows: [][]any{{nil, unknownEnum}}}, "unknown ReferenceTypes value 99"},
		"KeyTypes":       {pgqtest.Rule{Match: elemSemKeys, Rows: [][]any{{unknownEnum, "urn:x"}}}, "unknown KeyTypes value 99"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildCapability(withRules(t, elementRules(), tc.rule))
			wantUnknownEnum(t, err, tc.want)
		})
	}
}

const (
	propertyDetail = "FROM property_element WHERE"
	rangeDetail    = "FROM range_element WHERE"
	eventDetail    = "FROM basic_event_element WHERE"
	listDetail     = "FROM submodel_element_list WHERE"
	// propertyValueID has no row: the Property has no valueId.
	propertyValueID = "FROM property_element_payload"

	xsdKnown         = 0  // any DataTypeDefXSD value the SDK knows
	smeTypeProperty  = 10 // aastypes.AASSubmodelElementsProperty
	directionOutput  = 1  // aastypes.DirectionOutput
	stateOn          = 0  // aastypes.StateOfEventOn
	entitySelfManage = 1  // aastypes.EntityTypeSelfManagedEntity
)

func TestUnknownEnumInElementDetailIsAnError(t *testing.T) {
	for name, tc := range map[string]struct {
		mt     aastypes.ModelType
		detail []pgqtest.Rule
		want   string
	}{
		"Property valueType": {
			aastypes.ModelTypeProperty,
			[]pgqtest.Rule{{Match: propertyDetail, Rows: [][]any{{unknownEnum, "x", nil, nil, nil, nil, nil}}}},
			"unknown DataTypeDefXSD value 99",
		},
		"Range valueType": {
			aastypes.ModelTypeRange,
			[]pgqtest.Rule{{Match: rangeDetail, Rows: [][]any{{unknownEnum, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil}}}},
			"unknown DataTypeDefXSD value 99",
		},
		"Entity entityType": {
			aastypes.ModelTypeEntity,
			[]pgqtest.Rule{{Match: entityDetail, Rows: [][]any{{unknownEnum, nil, nil}}}},
			"unknown EntityType value 99",
		},
		"BasicEventElement direction": {
			aastypes.ModelTypeBasicEventElement,
			[]pgqtest.Rule{{Match: eventDetail, Rows: [][]any{{nil, unknownEnum, stateOn, nil, nil, nil, nil, nil}}}},
			"unknown Direction value 99",
		},
		"BasicEventElement state": {
			aastypes.ModelTypeBasicEventElement,
			[]pgqtest.Rule{{Match: eventDetail, Rows: [][]any{{nil, directionOutput, unknownEnum, nil, nil, nil, nil, nil}}}},
			"unknown StateOfEvent value 99",
		},
		"SubmodelElementList typeValueListElement": {
			aastypes.ModelTypeSubmodelElementList,
			[]pgqtest.Rule{{Match: listDetail, Rows: [][]any{{nil, unknownEnum, nil, nil}}}, {Match: childElems}},
			"unknown AASSubmodelElements value 99",
		},
		"SubmodelElementList valueTypeListElement": {
			aastypes.ModelTypeSubmodelElementList,
			[]pgqtest.Rule{{Match: listDetail, Rows: [][]any{{nil, smeTypeProperty, unknownEnum, nil}}}, {Match: childElems}},
			"unknown DataTypeDefXSD value 99",
		},
	} {
		t.Run(name, func(t *testing.T) {
			q := withRules(t, append(elementRules(), tc.detail...))
			_, err := buildElementMap(withTemporalStorage(context.Background(), temporalTyped), q, 7, tc.mt, "e", "")
			wantUnknownEnum(t, err, tc.want)
		})
	}
}

// The same rows with known values still reconstruct, so the tests above fail
// on the enum and not on the scripted rows.
func TestKnownEnumInElementDetail(t *testing.T) {
	for name, tc := range map[string]struct {
		mt     aastypes.ModelType
		detail []pgqtest.Rule
	}{
		"Property": {aastypes.ModelTypeProperty,
			[]pgqtest.Rule{{Match: propertyDetail, Rows: [][]any{{xsdKnown, "x", nil, nil, nil, nil, nil}}}, {Match: propertyValueID}}},
		"Range": {aastypes.ModelTypeRange, []pgqtest.Rule{{Match: rangeDetail, Rows: [][]any{{xsdKnown, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil}}}}},
		"Entity": {aastypes.ModelTypeEntity,
			[]pgqtest.Rule{{Match: entityDetail, Rows: [][]any{{entitySelfManage, nil, nil}}}, {Match: childElems}}},
		"BasicEventElement": {aastypes.ModelTypeBasicEventElement,
			[]pgqtest.Rule{{Match: eventDetail, Rows: [][]any{{nil, directionOutput, stateOn, nil, nil, nil, nil, nil}}}}},
		"SubmodelElementList": {aastypes.ModelTypeSubmodelElementList,
			[]pgqtest.Rule{{Match: listDetail, Rows: [][]any{{nil, smeTypeProperty, xsdKnown, nil}}}, {Match: childElems}}},
	} {
		t.Run(name, func(t *testing.T) {
			q := withRules(t, append(elementRules(), tc.detail...))
			if _, err := buildElementMap(withTemporalStorage(context.Background(), temporalTyped), q, 7, tc.mt, "e", ""); err != nil {
				t.Fatalf("buildElementMap: %v", err)
			}
		})
	}
}
