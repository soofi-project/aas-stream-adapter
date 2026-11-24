package replica

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// A TRUNCATE carries no rows to derive an event from; the derivers never see
// it, or their row-based resolution fails on every redelivery.
func TestDeriversDoNotSeeTruncates(t *testing.T) {
	e := NewEngine(EngineConfig{})
	tg := cdc.TxGroup{
		CommitLSN: 0x10,
		Changes: []cdc.Change{
			{Type: cdc.Truncate, Table: "submodel"},
			{Type: cdc.Update, Table: "property_element"},
		},
		Tables: map[string]bool{"submodel": true, "property_element": true},
	}
	got := e.withoutTruncates(tg)
	if len(got.Changes) != 1 || got.Changes[0].Table != "property_element" {
		t.Fatalf("changes = %+v", got.Changes)
	}
	if got.Tables["submodel"] || !got.Tables["property_element"] {
		t.Fatalf("tables = %v", got.Tables)
	}
	if len(tg.Changes) != 2 || !tg.Tables["submodel"] {
		t.Fatal("the commit itself was modified; the apply still needs the TRUNCATE")
	}
}
