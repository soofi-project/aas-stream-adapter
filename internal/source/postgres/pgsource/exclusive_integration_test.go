//go:build integration

package pgsource

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// TestOpenRefusesAReplicaInUse: a second process on the replica another
// process runs on is refused before it writes anything, even with
// SOURCE_REPLICA_RESEED=1. Without the lock that re-seed would empty the
// first process's replica and overwrite its position.
func TestOpenRefusesAReplicaInUse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	must(t, st.API.CreateShell(itest.GoShell("urn:itest:exclusive:aas")))

	open := func(slot string, reseed bool) (*Process, error) {
		return Open(ctx, Config{
			PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: slot,
			Reseed: reseed, Streams: gateStreams(gateLogger()), Logger: gateLogger(),
		})
	}

	first, err := open("itest_exclusive_a", false)
	must(t, err)
	t.Cleanup(first.Close)
	before := replicaPosition(ctx, t, first)

	if p, err := open("itest_exclusive_b", true); !errors.Is(err, replica.ErrReplicaInUse) {
		if p != nil {
			p.Close()
		}
		t.Fatalf("second process on the same replica: err = %v, want ErrReplicaInUse", err)
	}
	if after := replicaPosition(ctx, t, first); after != before {
		t.Fatalf("the refused process moved the replica from %s to %s", before, after)
	}

	// Once the first process is gone, the replica is free: the permitted
	// re-seed for the other slot now runs.
	first.Close()
	second, err := open("itest_exclusive_b", true)
	if err != nil {
		t.Fatalf("after the first process closed: %v", err)
	}
	second.Close()
}

func replicaPosition(ctx context.Context, t *testing.T, p *Process) string {
	t.Helper()
	lsn, ok, err := replica.ReadState(ctx, p.replica)
	must(t, err)
	if !ok {
		t.Fatal("the replica holds no state")
	}
	return lsn.String()
}
