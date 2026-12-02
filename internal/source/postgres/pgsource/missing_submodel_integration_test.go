//go:build integration

package pgsource

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// divergedStack starts BaSyx Go with smID holding Coll (a1) and top, opens
// the source, and removes smID's submodel row from the replica under the
// replication role, so nothing cascades: the replica has diverged. The
// engine starts with the returned source's first drain.
func divergedStack(ctx context.Context, t *testing.T, smID, slot string) (itest.BasyxGoStack, *Process) {
	t.Helper()
	st := itest.StartBasyxGoStack(ctx, t)
	must(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(smID, "Coll", "a1")))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: slot,
		Streams: priorImageStreams(), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	rp, err := replica.OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	defer rp.Close()
	tag, err := rp.Exec(ctx, `DELETE FROM submodel WHERE submodel_identifier = $1`, smID)
	must(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("deleted %d submodel rows on the replica, want 1", tag.RowsAffected())
	}
	// The element rows stay: this is "element present, submodel missing",
	// not "element absent".
	var elements int
	must(t, rp.QueryRow(ctx, `SELECT count(*) FROM submodel_element WHERE idshort_path = 'Coll.a1'`).Scan(&elements))
	if elements != 1 {
		t.Fatalf("replica holds %d Coll.a1 element rows, want 1", elements)
	}

	src, err := p.Source("submodel")
	must(t, err)
	_, err = src.Start(ctx, nil)
	must(t, err)
	return st, p
}

// awaitMissingSubmodelDivergence waits for the engine to stop and checks that
// it stopped with the missing-submodel divergence.
func awaitMissingSubmodelDivergence(t *testing.T, p *Process) {
	t.Helper()
	itest.Eventually(t, 60*time.Second, func() error {
		if p.Err() == nil {
			return fmt.Errorf("engine still running")
		}
		return nil
	})
	err := p.Err()
	if !errors.Is(err, replica.ErrDiverged) || !strings.Contains(err.Error(), "which the replica does not have") {
		t.Fatalf("engine stopped with %v, want the missing-submodel divergence", err)
	}
}

// TestElementOfMissingSubmodelStopsEngine: the replica has lost a submodel
// row. An element created in that submodel on the primary applies without
// error, since the replica's foreign keys are off; the deriver must stop the
// engine instead of dropping the event.
func TestElementOfMissingSubmodelStopsEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	const smID = "urn:missing:sm"
	st, p := divergedStack(ctx, t, smID, "missing_submodel")
	must(t, st.API.CreateElement(smID, "", itest.GoProperty("late", "1")))
	awaitMissingSubmodelDivergence(t, p)
}

// TestValueUpdateOfMissingSubmodelStopsEngine: the same divergence, met by a
// PATCH $value. BaSyx Go writes only the property_element row then, so the
// deriver resolves the element through its owner query rather than through
// an element tuple. That path must stop the engine as well.
func TestValueUpdateOfMissingSubmodelStopsEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	const smID = "urn:missing:sm:value"
	st, p := divergedStack(ctx, t, smID, "missing_submodel_value")
	must(t, st.API.PatchValue(smID, "Coll.a1", "changed"))
	awaitMissingSubmodelDivergence(t, p)
}
