//go:build integration

package cdc

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// A primary configured away from the defaults must not change the text of
// the values pgoutput sends. The reader here stands for the replica: a
// session under PostgreSQL's defaults parses the text and compares it with
// the stored value. Without the pin, DateStyle "SQL, DMY" sends 02/12/2026
// (read back as 12 February) and extra_float_digits = 0 rounds a float8.
func TestReplicationConnectionPinsValueText(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgresWith(ctx, t, map[string]string{
		"datestyle":          "SQL, DMY",
		"intervalstyle":      "sql_standard",
		"extra_float_digits": "0",
	})

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()
	var style string
	if err := pool.QueryRow(ctx, `SHOW datestyle`).Scan(&style); err != nil || style != "SQL, DMY" {
		t.Fatalf("primary datestyle = %q (%v), want SQL, DMY: the test would prove nothing", style, err)
	}

	const slot, pub = "fmt_slot", "fmt_pub"
	for _, stmt := range []string{
		`CREATE TABLE fmt (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, tstz TIMESTAMPTZ, iv INTERVAL, f FLOAT8)`,
		`CREATE PUBLICATION ` + pub + ` FOR TABLE fmt`,
		`SELECT pg_create_logical_replication_slot('` + slot + `', 'pgoutput')`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup: %q: %v", stmt, err)
		}
	}

	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	s, err := NewWalStreamer(streamCtx, WalStreamerConfig{
		ReplURI: conns.ReplURI, QueryURI: conns.QueryURI, SlotName: slot, Publication: pub,
		Logger: slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	if err != nil {
		t.Fatalf("NewWalStreamer: %v", err)
	}
	defer s.Close()
	got := make(chan TxGroup, 1)
	go func() {
		_ = s.Stream(streamCtx, 0, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()
	awaitSlotActive(ctx, t, pool, slot)

	if _, err := pool.Exec(ctx, `INSERT INTO fmt VALUES (1, '2026-12-02', '2026-12-02 10:11:12',
		'2026-12-02 10:11:12+01', '1 day -02:03:04', 0.1::float8 + 0.2::float8)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	ch := drainOne(ctx, t, got, "insert").Changes[0]

	// The replica's side: PostgreSQL's defaults, set explicitly so the
	// container's settings above do not leak in.
	cfg, err := pgxpool.ParseConfig(conns.QueryURI)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["datestyle"] = "ISO, MDY"
	cfg.ConnConfig.RuntimeParams["intervalstyle"] = "postgres"
	reader, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	for col, cast := range map[string]string{"d": "date", "ts": "timestamp", "tstz": "timestamptz", "iv": "interval", "f": "float8"} {
		var same bool
		if err := reader.QueryRow(ctx, `SELECT $1::`+cast+` = `+col+` FROM fmt WHERE id = 1`,
			string(ch.Columns[col])).Scan(&same); err != nil {
			t.Errorf("%s: parse %q: %v", col, ch.Columns[col], err)
			continue
		}
		if !same {
			t.Errorf("%s: %q reads back as a different value", col, ch.Columns[col])
		}
	}
	if d := string(ch.Columns["d"]); d != "2026-12-02" {
		t.Errorf("date text = %q, want ISO 2026-12-02", d)
	}
}
