package submodel

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// A value-only PATCH followed by a DELETE of the owning submodel is enough to
// lose the PATCH's event, and no concurrency is needed for it.
//
// The sequence is two ordinary transactions:
//
//	tx A: UPDATE property_element SET value_num = … WHERE id = 42
//	tx B: DELETE FROM submodel …   (cascades to submodel_element, property_element)
//
// The adapter reads the WAL behind the writer, so by the time it processes tx A
// the database is already in tx B's state. tx A's WAL record carries only
// property_element columns — not the idShort path, not the submodel identifier
// (see docs/knowledge/findings/idta/event-inhalt-aus-dem-log.md) — so identity
// has to be resolved by query, and that query now finds nothing.
//
// This is the same shape as the value re-read that walvalues.go fixes, and it is
// *not* fixed by it: the value overlay puts the committed value back, but there
// is no path to address it with. The overlay closes the "wrong value" half of
// the race; this is the "no row at all" half.
//
// The test pins current behaviour rather than asserting the behaviour we want:
// the change is dropped with a warning and the event is never published. It
// exists so the gap is executable and visible, not to bless it.
func TestResolveTouchedRoots_OwnerDeletedBeforeProcessing(t *testing.T) {
	a := newTestAdapter(t)
	queried := 0
	a.queryOwner = func(context.Context, string) (string, string, error) {
		queried++
		// What the join returns once the submodel (and its cascade) is gone.
		return "", "", pgx.ErrNoRows
	}

	tg := cdc.TxGroup{
		Tables: map[string]bool{"property_element": true},
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{
				"id": "42", "value_num": "1000001",
			}),
		},
	}

	roots := a.resolveTouchedRoots(context.Background(), tg)

	if queried != 1 {
		t.Fatalf("queryOwner called %d times, want 1 — identity is resolved by query on this path", queried)
	}
	if len(roots) != 0 {
		t.Fatalf("resolved %d roots, want 0 — the owner row is gone", len(roots))
	}
	// The committed value change produced no event at all. Convergent for a
	// state replica (the delete follows and the end state is right), but a real
	// loss for an event stream: the paper claims delivery of every committed
	// value, and this one is never delivered.
	t.Log("known gap: the PATCH's event is dropped because its owner row was deleted before processing")
}

// The same commit that deletes the element carries its own submodel_element
// tuple, and under REPLICA IDENTITY FULL that tuple is self-describing. Identity
// then needs no query at all — which is why the delete of an element is *not*
// affected by the gap above, and shows what a log-carried identity would buy.
func TestResolveTouchedRoots_DeleteTupleCarriesItsOwnIdentity(t *testing.T) {
	a := newTestAdapter(t)
	a.queryIdent = func(context.Context, string) (string, error) {
		return "https://example.com/sm/1", nil
	}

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
