package submodel

import (
	"fmt"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// beeTuple is a submodel_element tuple of model type BasicEventElement.
func beeTuple(ct cdc.ChangeType, id string) cdc.Change {
	return change("submodel_element", ct, "id", id, "submodel_id", "1", "idshort_path", "Evt",
		"model_type", fmt.Sprint(int(aastypes.ModelTypeBasicEventElement)))
}

// The element derivation reports the commit's mark to the engine; the
// submodel derivation (whole-submodel events, held by the barrier anyway)
// does not.
func TestElementDerivationIsRegistrationChanger(t *testing.T) {
	var dv replica.Derivation = &elementDerivation{tg: cdc.TxGroup{Changes: []cdc.Change{beeTuple(cdc.Update, "e1")}}}
	rc, ok := dv.(replica.RegistrationChanger)
	if !ok || !rc.ChangesRegistrations() {
		t.Fatalf("element derivation of a BEE commit: RegistrationChanger %v, marked %v", ok, ok && rc.ChangesRegistrations())
	}
	if _, ok := replica.Derivation(&submodelDerivation{}).(replica.RegistrationChanger); ok {
		t.Errorf("submodel derivation reports registration changes")
	}
}

// #248: an element commit that writes a BasicEventElement is marked; one that
// writes only other elements is not.
func TestElementDerivationChangesRegistrations(t *testing.T) {
	cases := []struct {
		name    string
		changes []cdc.Change
		want    bool
	}{
		{"BEE field row (observed, messageBroker, topic, state)", []cdc.Change{change("basic_event_element", cdc.Update, "id", "e1")}, true},
		{"BEE element inserted", []cdc.Change{beeTuple(cdc.Insert, "e1")}, true},
		{"BEE element deleted (container removed)", []cdc.Change{smeTuple(cdc.Delete, "c1", "1", "", "Events"), beeTuple(cdc.Delete, "e1")}, true},
		{"property value only", []cdc.Change{change("property_element", cdc.Update, "id", "e1")}, false},
		{"property element row", []cdc.Change{smeTuple(cdc.Update, "e1", "1", "", "Temp")}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := writesBasicEventElement(tc.changes); got != tc.want {
				t.Errorf("writesBasicEventElement = %v, want %v", got, tc.want)
			}
		})
	}
}
