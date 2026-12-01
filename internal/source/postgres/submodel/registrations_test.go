package submodel

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// beeTuple is a submodel_element tuple of model type BasicEventElement.
func beeTuple(ct cdc.ChangeType, id string) cdc.Change {
	return change("submodel_element", ct, "id", id, "submodel_id", "1", "idshort_path", "Evt",
		"model_type", fmt.Sprint(int(aastypes.ModelTypeBasicEventElement)))
}

// The element derivation reports Resolve's answer to the engine; the
// submodel derivation (whole-submodel events, held by the barrier anyway)
// does not report one.
func TestElementDerivationIsRegistrationChanger(t *testing.T) {
	for _, marked := range []bool{true, false} {
		rc, ok := replica.Derivation(&elementDerivation{marked: marked}).(replica.RegistrationChanger)
		if !ok || rc.ChangesRegistrations() != marked {
			t.Errorf("element derivation marked=%v: RegistrationChanger %v", marked, ok)
		}
	}
	if _, ok := replica.Derivation(&submodelDerivation{}).(replica.RegistrationChanger); ok {
		t.Errorf("submodel derivation reports registration changes")
	}
}

// preWithTypes is a pre-commit state knowing element e1 as a
// BasicEventElement and p1 as a Property, both in submodel urn:sm.
func preWithTypes() *fakeState {
	pre := newState("pre")
	pre.idents["1"] = "urn:sm"
	pre.owners["e1"] = [2]string{"urn:sm", "e1"}
	pre.owners["p1"] = [2]string{"urn:sm", "p1"}
	pre.types = map[string]aastypes.ModelType{"e1": aastypes.ModelTypeBasicEventElement, "p1": aastypes.ModelTypeProperty}
	return pre
}

// #248: an element commit that adds, removes or changes a BasicEventElement
// is marked, also when only the semanticId of an existing one changes; one
// that writes only other elements is not.
func TestChangesBasicEventElement(t *testing.T) {
	cases := []struct {
		name    string
		changes []cdc.Change
		want    bool
	}{
		{"BEE field row (observed, messageBroker, topic, state)", []cdc.Change{change("basic_event_element", cdc.Update, "id", "e1")}, true},
		{"BEE element inserted", []cdc.Change{beeTuple(cdc.Insert, "e1")}, true},
		{"BEE element deleted (container removed)", []cdc.Change{smeTuple(cdc.Delete, "c1", "1", "", "Events"), beeTuple(cdc.Delete, "e1")}, true},
		{"semanticId of a BEE", []cdc.Change{change("submodel_element_semantic_id_reference_key", cdc.Update, "reference_id", "e1")}, true},
		{"semanticId of a property", []cdc.Change{change("submodel_element_semantic_id_reference", cdc.Update, "id", "p1")}, false},
		{"property value only", []cdc.Change{change("property_element", cdc.Update, "id", "p1")}, false},
		{"property element row", []cdc.Change{smeTuple(cdc.Update, "p1", "1", "", "Temp")}, false},
		// AASd-115: the semanticIdListElement of a BEE list is the semanticId
		// of every item without one.
		{"BEE list row (semanticIdListElement)", []cdc.Change{change("submodel_element_list", cdc.Update, "id", "l1",
			"type_value_list_element", fmt.Sprint(int(aastypes.AASSubmodelElementsBasicEventElement)))}, true},
		{"property list row", []cdc.Change{change("submodel_element_list", cdc.Update, "id", "l2",
			"type_value_list_element", fmt.Sprint(int(aastypes.AASSubmodelElementsProperty)))}, false},
		{"list row that was a BEE list (old tuple)", []cdc.Change{{Type: cdc.Update, Table: "submodel_element_list",
			Columns:    map[string][]byte{"id": []byte("l1"), "type_value_list_element": []byte(fmt.Sprint(int(aastypes.AASSubmodelElementsProperty)))},
			OldColumns: map[string][]byte{"id": []byte("l1"), "type_value_list_element": []byte(fmt.Sprint(int(aastypes.AASSubmodelElementsBasicEventElement)))},
		}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := changesBasicEventElement(context.Background(), preWithTypes(), tc.changes)
			if err != nil || got != tc.want {
				t.Errorf("changesBasicEventElement = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

// A semanticId row of an element whose submodel_element row is in the same
// commit needs no read: the row already tells its type.
func TestChangesBasicEventElementReadsOnlyUntypedElements(t *testing.T) {
	pre := preWithTypes()
	changes := []cdc.Change{smeTuple(cdc.Insert, "n1", "1", "", "New"), change("submodel_element_semantic_id_reference", cdc.Insert, "id", "n1")}
	if got, err := changesBasicEventElement(context.Background(), pre, changes); err != nil || got {
		t.Fatalf("changesBasicEventElement = %v, %v; want false", got, err)
	}
	if len(pre.reads) != 0 {
		t.Errorf("reads = %v, want none", pre.reads)
	}
}

// Resolve marks the element derivation of a commit that only changes a
// BasicEventElement's semanticId.
func TestResolveMarksSemanticIDChangeOfBEE(t *testing.T) {
	pre := preWithTypes()
	d := NewDeriver(false, slog.Default())
	d.reader = func(pgq.Querier) stateReader { return pre }
	c := change("submodel_element_semantic_id_reference_key", cdc.Update, "reference_id", "e1")
	tg := cdc.TxGroup{Changes: []cdc.Change{c}, Tables: map[string]bool{c.Table: true}}
	dv, err := d.Resolve(context.Background(), preQ, tg)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if rc, ok := dv.(replica.RegistrationChanger); !ok || !rc.ChangesRegistrations() {
		t.Errorf("semanticId change of a BEE not marked")
	}
}
