//go:build integration

package replica

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestMeasureColdStart measures one cold start against an existing primary,
// typically the evaluation's 40k-shell dataset, and a dedicated, freshly
// migrated replica. It is a measurement, not a gate, and is skipped unless
// both DSNs are given:
//
//	REPLICA_MEASURE_PRIMARY_URI   query DSN of the primary (the replication
//	                              DSN is derived from it)
//	REPLICA_MEASURE_REPLICA_URI   DSN of the replica database
//	REPLICA_MEASURE_WORKERS       parallel COPY streams / index builds (default 4)
//
// The slot and publication it creates on the primary are dropped afterwards,
// so the primary's WAL is not pinned once the measurement ends.
func TestMeasureColdStart(t *testing.T) {
	primaryURI := os.Getenv("REPLICA_MEASURE_PRIMARY_URI")
	replicaURI := os.Getenv("REPLICA_MEASURE_REPLICA_URI")
	if primaryURI == "" || replicaURI == "" {
		t.Skip("REPLICA_MEASURE_PRIMARY_URI / REPLICA_MEASURE_REPLICA_URI not set")
	}
	workers := 4
	if s := os.Getenv("REPLICA_MEASURE_WORKERS"); s != "" {
		n, err := strconv.Atoi(s)
		must(t, err)
		workers = n
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()

	primary, err := pgxpool.New(ctx, primaryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replica, err := OpenPool(ctx, replicaURI)
	must(t, err)
	t.Cleanup(replica.Close)

	const slot, pub = "replica_measure", "replica_measure_pub"
	t.Cleanup(func() {
		c := context.Background()
		if _, err := primary.Exec(c, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1`, slot); err != nil {
			t.Logf("drop slot: %v", err)
		}
		if _, err := primary.Exec(c, `DROP PUBLICATION IF EXISTS `+pub); err != nil {
			t.Logf("drop publication: %v", err)
		}
	})

	var shells int
	must(t, primary.QueryRow(ctx, `SELECT count(*) FROM aas`).Scan(&shells))

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p, err := Prepare(ctx, PrepareConfig{
		PrimaryReplURI: primaryURI + "&replication=database",
		Primary:        primary,
		Replica:        replica,
		SlotName:       slot,
		Publication:    pub,
		Reseed:         true,
		SeedWorkers:    workers,
		Logger:         log,
	})
	must(t, err)
	if p.Seed == nil {
		t.Fatal("no seed happened")
	}
	s := p.Seed
	t.Logf("COLD START shells=%d workers=%d tables=%d indexes=%d copy=%s index_build=%s analyze=%s total=%s replica_bytes=%d (%.2f GiB)",
		shells, workers, s.Tables, s.Indexes, s.CopyDuration.Round(time.Millisecond),
		s.IndexDuration.Round(time.Millisecond), s.AnalyzeDuration.Round(time.Millisecond),
		s.Total.Round(time.Millisecond), s.ReplicaBytes, float64(s.ReplicaBytes)/(1<<30))

	rows, err := replica.Query(ctx, `
		SELECT relname, pg_table_size(oid), pg_indexes_size(oid)
		FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace
		ORDER BY pg_total_relation_size(oid) DESC LIMIT 8`)
	must(t, err)
	for rows.Next() {
		var name string
		var heap, idx int64
		must(t, rows.Scan(&name, &heap, &idx))
		t.Logf("  %-32s heap %6.0f MiB  indexes %6.0f MiB", name, float64(heap)/(1<<20), float64(idx)/(1<<20))
	}
	must(t, rows.Err())
}
