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

// divergedShellStack starts BaSyx Go with the parity shell, opens the
// source, and removes the shell's aas row from the replica under the
// replication role, so nothing cascades: the replica has diverged. The
// engine starts with the aas stream's first drain.
func divergedShellStack(ctx context.Context, t *testing.T, slot string) (itest.BasyxGoStack, *Process) {
	t.Helper()
	st := itest.StartBasyxGoStack(ctx, t)
	must(t, st.API.CreateShell(shellParityShell()))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: slot,
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	rp, err := replica.OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	defer rp.Close()
	tag, err := rp.Exec(ctx, `DELETE FROM aas WHERE aas_id = $1`, shellParityID)
	must(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("deleted %d aas rows on the replica, want 1", tag.RowsAffected())
	}
	// The side rows stay: this is "side row present, shell missing", not
	// "side row absent".
	var rows int
	must(t, rp.QueryRow(ctx, `SELECT count(*) FROM asset_information ai JOIN specific_asset_id s ON s.asset_information_id = ai.asset_information_id`).Scan(&rows))
	if rows != len(shellParitySpecificAssetIDs()) {
		t.Fatalf("replica holds %d specificAssetIds of the shell, want %d", rows, len(shellParitySpecificAssetIDs()))
	}

	src, err := p.Source("aas")
	must(t, err)
	_, err = src.Start(ctx, nil)
	must(t, err)
	return st, p
}

// awaitMissingShellDivergence waits for the engine to stop and checks that
// it stopped with the missing-shell divergence.
func awaitMissingShellDivergence(t *testing.T, p *Process) {
	t.Helper()
	itest.Eventually(t, 60*time.Second, func() error {
		if p.Err() == nil {
			return fmt.Errorf("engine still running")
		}
		return nil
	})
	err := p.Err()
	if !errors.Is(err, replica.ErrDiverged) || !strings.Contains(err.Error(), "which the replica does not have") {
		t.Fatalf("engine stopped with %v, want the missing-shell divergence", err)
	}
}

// TestSubmodelReferenceOfMissingShellStopsEngine: the replica has lost a
// shell row. A submodel reference added to that shell on the primary applies
// without error, since the replica's foreign keys are off; the deriver must
// stop the engine instead of dropping the event.
func TestSubmodelReferenceOfMissingShellStopsEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st, p := divergedShellStack(ctx, t, "missing_shell_ref")
	must(t, st.API.CreateSubmodelReference(shellParityID, spSubmodelRef(shellParitySM3, "")))
	awaitMissingShellDivergence(t, p)
}

// TestSpecificAssetIDOfMissingShellStopsEngine: the same divergence, met by
// an asset-information PUT that changes only a specificAssetId. BaSyx Go
// writes only the specific_asset_id row then, which the deriver resolves to
// the shell through the replica's own rows.
func TestSpecificAssetIDOfMissingShellStopsEngine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st, p := divergedShellStack(ctx, t, "missing_shell_specific")
	must(t, st.API.PutAssetInformation(shellParityID, shellParityAssetInformation(shellParityChangedSpecificAssetIDs())))
	awaitMissingShellDivergence(t, p)
}
