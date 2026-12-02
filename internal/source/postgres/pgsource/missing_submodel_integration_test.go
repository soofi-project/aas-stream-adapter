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

// TestElementOfMissingSubmodelStopsEngine: the replica has lost a submodel
// row (divergence, provoked here by deleting it under the replication role,
// so nothing cascades). An element created in that submodel on the primary
// applies without error, since the replica's foreign keys are off; the
// deriver must stop the engine instead of dropping the event.
func TestElementOfMissingSubmodelStopsEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	const smID = "urn:missing:sm"
	must(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(smID, "Coll", "a1")))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "missing_submodel",
		Streams: priorImageStreams(), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	rp, err := replica.OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(rp.Close)
	tag, err := rp.Exec(ctx, `DELETE FROM submodel WHERE submodel_identifier = $1`, smID)
	must(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("deleted %d submodel rows on the replica, want 1", tag.RowsAffected())
	}

	// The engine starts with the first drain.
	src, err := p.Source("submodel")
	must(t, err)
	_, err = src.Start(ctx, nil)
	must(t, err)

	must(t, st.API.CreateElement(smID, "", itest.GoProperty("late", "1")))

	itest.Eventually(t, 60*time.Second, func() error {
		if p.Err() == nil {
			return fmt.Errorf("engine still running")
		}
		return nil
	})
	err = p.Err()
	if !errors.Is(err, replica.ErrDiverged) || !strings.Contains(err.Error(), "which the replica does not have") {
		t.Fatalf("engine stopped with %v, want the missing-submodel divergence", err)
	}
}
