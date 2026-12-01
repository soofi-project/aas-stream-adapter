//go:build integration

package cdc

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestReplicationURI_DerivedDSNDrivesBothProtocols is the deployment case:
// only ONE DSN is configured (SOURCE_URI), because that is all
// wiring.newPostgresSource passes to the source adapters, and it has to be the
// query DSN. The replication connection is then derived from it.
//
// The unit test for ReplicationURI only pins string shapes. This one pins that
// the derived DSN is one PostgreSQL actually accepts as a replication
// connection, while the configured DSN still serves ordinary queries — the two
// protocols are mutually exclusive on a single connection, which is why the old
// `replURI = cfg.URI` fallback could never have worked and the postgres adapter
// was not deployable from the environment at all.
func TestReplicationURI_DerivedDSNDrivesBothProtocols(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)

	// Everything below is derived from this single value, exactly as an
	// adapter constructed with only Config.URI would do.
	configuredURI := conns.QueryURI

	pool, err := pgxpool.New(ctx, configuredURI)
	if err != nil {
		t.Fatalf("query pool: %v", err)
	}
	defer pool.Close()
	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	// The publication and slot come from replica.Prepare in production; here
	// they are set up over the configured (query) DSN.
	ensureTestSlot(ctx, t, configuredURI, "derived_dsn_slot", "derived_dsn_pub")

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	s, err := NewWalStreamer(ctx, WalStreamerConfig{
		ReplURI:     ReplicationURI(configuredURI),
		QueryURI:    configuredURI,
		SlotName:    "derived_dsn_slot",
		Publication: "derived_dsn_pub",
		Logger:      log,
	})
	if err != nil {
		t.Fatalf("NewWalStreamer with derived replication DSN: %v", err)
	}
	defer s.Close()

	// Query protocol: EnsureReplicaIdentityFull reads pg_class over the query
	// pool, which the configured DSN opened.
	if err := s.EnsureReplicaIdentityFull(ctx, "public.test_wal"); err != nil {
		t.Fatalf("EnsureReplicaIdentityFull over the configured DSN: %v", err)
	}

	// Replication protocol: START_REPLICATION and a decoded commit over the
	// connection the derived DSN opened.
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	got := make(chan TxGroup, 1)
	streamErr := make(chan error, 1)
	go func() {
		streamErr <- s.Stream(streamCtx, 0, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()
	awaitSlotActive(ctx, t, pool, "derived_dsn_slot")
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'derived', 1)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	select {
	case txg := <-got:
		if len(txg.Changes) != 1 || string(txg.Changes[0].Columns["label"]) != "derived" {
			t.Fatalf("decoded commit = %+v, want the one insert", txg.Changes)
		}
	case err := <-streamErr:
		t.Fatalf("Stream over the derived replication DSN: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("no commit decoded over the derived replication DSN")
	}
}
