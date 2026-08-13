package submodel

import (
	"context"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// A value-only PATCH followed by a DELETE of the owning submodel used to lose
// the PATCH's event, and no concurrency was needed for it.
//
// The sequence is two ordinary transactions:
//
//	tx A: UPDATE property_element SET value_num = … WHERE id = 42
//	tx B: DELETE FROM submodel …   (cascades to submodel_element, property_element)
//
// The adapter reads the WAL behind the writer, so by the time it processes tx A
// the database is already in tx B's state. tx A's WAL record carries only
// property_element columns — not the idShort path, not the submodel identifier
// — so identity used to be resolved by query, and that query found nothing:
// the change was dropped with a warning and never published. Convergent for a
// state replica, since the delete follows and the end state is right, but a
// real loss for an event stream.
//
// It resolves now because identity comes from the index, which is advanced only
// after a transaction's events are emitted. While tx A is processed the index
// still holds the state tx A committed against, whatever the database has since
// become.
func TestResolveTouchedRoots_OwnerDeletedBeforeProcessing(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 7, "https://example.com/sm/1")
	putElement(t, a, 42, 7, 42, "Nest")

	tg := cdc.TxGroup{
		Tables: map[string]bool{"property_element": true},
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{
				"id": "42", "value_num": "1000001",
			}),
		},
	}

	roots := a.resolveTouchedRoots(context.Background(), tg)

	// newTestAdapter's queryOwner fails the test if called: nothing is asked of
	// the database, so it does not matter that the row is already gone there.
	if len(roots) != 1 {
		t.Fatalf("resolved %d roots, want 1 — the index still holds tx A's state", len(roots))
	}
	if roots[0].smID != "https://example.com/sm/1" || roots[0].idShortPath != "Nest" {
		t.Errorf("got %+v, want the submodel and path as of tx A", roots[0])
	}

	// tx B, applied afterwards, removes what it deleted — so a later event
	// about the same surrogate no longer resolves to a submodel that is gone.
	if err := a.applyIndexNow(cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(200),
		Changes: []cdc.Change{
			change("submodel", cdc.Delete, map[string]string{
				"id": "7", "submodel_identifier": "https://example.com/sm/1",
			}),
			change("submodel_element", cdc.Delete, map[string]string{
				"id": "42", "submodel_id": "7", "root_sme_id": "42", "idshort_path": "Nest",
			}),
		},
	}); err != nil {
		t.Fatalf("applyIndexNow(tx B): %v", err)
	}
	if _, found, _ := a.index.Element(42); found {
		t.Error("the cascaded element delete was not applied to the index")
	}
	if _, found, _ := a.index.SubmodelIdentifier(7); found {
		t.Error("the submodel delete was not applied to the index")
	}
}

// The same commit that deletes the element carries its own submodel_element
// tuple, and under REPLICA IDENTITY FULL that tuple is self-describing. Identity
// then needs neither a query nor the index — the log speaks about its own
// transaction, which is why an element delete was never affected by the gap
// above.
func TestResolveTouchedRoots_DeleteTupleCarriesItsOwnIdentity(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 7, "https://example.com/sm/1")

	tg := cdc.TxGroup{
		Tables: map[string]bool{"submodel_element": true},
		Changes: []cdc.Change{
			change("submodel_element", cdc.Delete, map[string]string{
				"id": "42", "submodel_id": "7", "root_sme_id": "42",
				"idshort_path": "Nest.Inner",
			}),
		},
	}

	roots := a.resolveTouchedRoots(context.Background(), tg)

	if len(roots) != 1 {
		t.Fatalf("resolved %d roots, want 1 — the delete tuple is self-describing", len(roots))
	}
	if roots[0].idShortPath != "Nest.Inner" {
		t.Errorf("idShortPath = %q, want %q from the tuple itself", roots[0].idShortPath, "Nest.Inner")
	}
	if roots[0].smID != "https://example.com/sm/1" {
		t.Errorf("smID = %q, want the resolved identifier", roots[0].smID)
	}
}
