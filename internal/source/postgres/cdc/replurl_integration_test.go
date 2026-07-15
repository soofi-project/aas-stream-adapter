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
// was not deployable from the environment at all (#125).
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

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	s, err := NewWalStreamer(ctx, WalStreamerConfig{
		ReplURI:     ReplicationURI(configuredURI),
		QueryURI:    configuredURI,
		SlotName:    "derived_dsn_slot",
		Publication: "derived_dsn_pub",
		Tables:      []string{"public.test_wal"},
		Logger:      log,
	})
	if err != nil {
		t.Fatalf("NewWalStreamer with derived replication DSN: %v", err)
	}
	defer s.Close()

	// CreatePublication runs over the query pool, CreateSlot over the
	// replication connection — so both protocols are exercised, on DSNs that
	// both came from the one configured value.
	if err := s.CreatePublication(ctx); err != nil {
		t.Fatalf("CreatePublication: %v", err)
	}
	defer s.DropPublication(context.Background())

	if err := s.CreateSlot(ctx); err != nil {
		t.Fatalf("CreateSlot: %v", err)
	}

	var exists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
		"derived_dsn_slot").Scan(&exists); err != nil {
		t.Fatalf("check slot: %v", err)
	}
	if !exists {
		t.Error("replication slot was not created from the derived DSN")
	}
}
