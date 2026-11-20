//go:build integration

package pgsource

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// TestMeasureThroughput drives sustained value-only PATCH load through BaSyx
// Go against an existing primary (the evaluation's 40k dataset) and measures
// what the replica costs under it: the commit-to-drain latency during the
// load (the database's commit instant until the drain hands the event to the
// pipeline) and how long the backlog takes to drain once the load stops.
// Publishing to a broker is not part of it. A measurement, not a gate; skipped
// unless the endpoints are given:
//
//	THROUGHPUT_PRIMARY_URI   query DSN of the primary
//	THROUGHPUT_REPLICA_URI   DSN of a migrated replica database
//	THROUGHPUT_BASYX_URL     BaSyx Go environment base URL
//	THROUGHPUT_PATTERN       hot (one submodel) | spread (100 submodels)
//	THROUGHPUT_RATE          PATCHes per second (default 400)
//	THROUGHPUT_SECONDS       load duration (default 60)
//	THROUGHPUT_MAX_BATCH     engine batch bound (default the engine's)
//
// The replica is re-seeded on every run (the slot is dropped afterwards so the
// primary's WAL is not pinned).
func TestMeasureThroughput(t *testing.T) {
	primaryURI, replicaURI, basyxURL := os.Getenv("THROUGHPUT_PRIMARY_URI"), os.Getenv("THROUGHPUT_REPLICA_URI"), os.Getenv("THROUGHPUT_BASYX_URL")
	if primaryURI == "" || replicaURI == "" || basyxURL == "" {
		t.Skip("THROUGHPUT_PRIMARY_URI / THROUGHPUT_REPLICA_URI / THROUGHPUT_BASYX_URL not set")
	}
	envInt := func(k string, def int) int {
		if v := os.Getenv(k); v != "" {
			n, err := strconv.Atoi(v)
			must(t, err)
			return n
		}
		return def
	}
	rate, seconds := envInt("THROUGHPUT_RATE", 400), envInt("THROUGHPUT_SECONDS", 60)
	pattern := os.Getenv("THROUGHPUT_PATTERN")
	if pattern == "" {
		pattern = "spread"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()

	primary, err := pgxpool.New(ctx, primaryURI)
	must(t, err)
	defer primary.Close()
	targets := 100
	if pattern == "hot" {
		targets = 1
	}
	rows, err := primary.Query(ctx, `
		SELECT s.submodel_identifier FROM submodel s
		JOIN submodel_element se ON se.submodel_id = s.id AND se.idshort_path = 'Signal_00'
		ORDER BY s.id LIMIT $1`, targets)
	must(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(t, err)
	if len(ids) != targets {
		t.Fatalf("found %d target submodels, want %d", len(ids), targets)
	}

	const slot = "throughput_replica"
	t.Cleanup(func() {
		_, _ = primary.Exec(context.Background(), `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1`, slot)
		_, _ = primary.Exec(context.Background(), `DROP PUBLICATION IF EXISTS `+slot+`_pub`)
	})
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	p, err := Open(ctx, Config{
		PrimaryURI: primaryURI, ReplicaURI: replicaURI, Slot: slot, Reseed: true,
		Streams: []Stream{{Name: "submodel", SourceName: pgSubmodel.SourceName,
			Deriver: pgSubmodel.NewDeriver(false, log), ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables}},
		Logger: log, MaxBatch: envInt("THROUGHPUT_MAX_BATCH", 0),
	})
	must(t, err)
	defer p.Close()

	src, err := p.Source("submodel")
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)

	var mu sync.Mutex
	var during []time.Duration
	var received atomic.Int64
	var loadEnded atomic.Bool
	lastItem := make(chan time.Time, 1)
	go func() {
		for it := range items {
			lat := time.Since(it.Event.OccurredAt())
			if !loadEnded.Load() {
				mu.Lock()
				during = append(during, lat)
				mu.Unlock()
			}
			received.Add(1)
			src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
			select {
			case <-lastItem:
			default:
			}
			lastItem <- time.Now()
		}
	}()

	api := itest.NewBasyxGoAPI(basyxURL)
	jobs := make(chan int, 2*rate)
	var ok, failed atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range jobs {
				if err := api.PatchValue(ids[n%len(ids)], "Signal_00", fmt.Sprintf("%d.5", n)); err != nil {
					failed.Add(1)
					continue
				}
				ok.Add(1)
			}
		}()
	}
	t.Logf("load: %s, %d target submodel(s), %d/s for %ds", pattern, len(ids), rate, seconds)
	start := time.Now()
	tick := time.NewTicker(time.Second / time.Duration(rate))
	sent, skipped := 0, 0
	for time.Since(start) < time.Duration(seconds)*time.Second {
		<-tick.C
		select {
		case jobs <- sent:
			sent++
		default:
			skipped++ // the writers could not keep the rate
		}
	}
	tick.Stop()
	close(jobs)
	wg.Wait()
	loadEnd := time.Now()
	loadEnded.Store(true)
	achieved := float64(ok.Load()) / loadEnd.Sub(start).Seconds()

	deadline := time.After(10 * time.Minute)
	for received.Load() < ok.Load() {
		select {
		case <-deadline:
			t.Fatalf("drained %d of %d events within 10 min", received.Load(), ok.Load())
		case <-time.After(100 * time.Millisecond):
		}
	}
	drain := (<-lastItem).Sub(loadEnd)
	if drain < 0 {
		drain = 0
	}

	mu.Lock()
	slices.Sort(during)
	pct := func(q float64) time.Duration {
		if len(during) == 0 {
			return 0
		}
		return during[min(len(during)-1, int(q*float64(len(during))))]
	}
	t.Logf("THROUGHPUT pattern=%s rate_target=%d achieved=%.0f/s patches_ok=%d failed=%d skipped=%d "+
		"commit_to_drain_during_load p50=%s p95=%s p99=%s (n=%d) backlog_drain_after_load=%s largest_batch=%d",
		pattern, rate, achieved, ok.Load(), failed.Load(), skipped,
		pct(0.50).Round(time.Millisecond), pct(0.95).Round(time.Millisecond), pct(0.99).Round(time.Millisecond),
		len(during), drain.Round(time.Millisecond), p.engine.LargestBatch())
	mu.Unlock()
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
}
