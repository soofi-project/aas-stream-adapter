//go:build integration

package replica

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// The reconstruction reads TIMESTAMPTZ values as text, and their offset
// follows the session time zone. OpenPool pins it to UTC, so an event does not
// change with the replica instance's configuration (here: a database default
// of Europe/Berlin).
func TestOpenPoolPinsUTC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	conns := itest.StartPostgres(ctx, t)

	admin, err := pgx.Connect(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	var db string
	if err := admin.QueryRow(ctx, `SELECT current_database()`).Scan(&db); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `ALTER DATABASE "`+db+`" SET timezone = 'Europe/Berlin'`); err != nil {
		t.Fatalf("set database time zone: %v", err)
	}
	admin.Close(ctx)

	pool, err := OpenPool(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("OpenPool: %v", err)
	}
	defer pool.Close()
	var tz, ts string
	if err := pool.QueryRow(ctx, `SHOW timezone`).Scan(&tz); err != nil {
		t.Fatal(err)
	}
	if tz != "UTC" {
		t.Errorf("session time zone = %q, want UTC", tz)
	}
	if err := pool.QueryRow(ctx,
		`SELECT trim(both '"' from to_json('2024-01-01T10:00:00+02:00'::timestamptz)::text)`).Scan(&ts); err != nil {
		t.Fatal(err)
	}
	if want := "2024-01-01T08:00:00+00:00"; ts != want {
		t.Errorf("timestamptz as text = %q, want %q", ts, want)
	}
}
