//go:build integration

package submodel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestSeedReader_Read pins the fetch-by-ID round trip
// route.MaintainerConfig.SeedReader's PostgreSQL backend relies on (#187):
// a live NewSeedReader against a real database returns the same document
// readFullSubmodel itself already returns for the identical row.
func TestSeedReader_Read(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	setupPool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer setupPool.Close()
	setupNullableSchema(ctx, t, setupPool)

	r, err := NewSeedReader(ctx, conns.QueryURI, nil)
	if err != nil {
		t.Fatalf("NewSeedReader: %v", err)
	}
	defer r.Close()

	t.Run("existing submodel", func(t *testing.T) {
		want, err := readFullSubmodel(ctx, setupPool, "urn:sm:nulltest", nil)
		if err != nil {
			t.Fatalf("readFullSubmodel (reference): %v", err)
		}
		got, err := r.Read(ctx, "urn:sm:nulltest")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if got.ID() != want.ID() {
			t.Errorf("Read().ID() = %q, want %q", got.ID(), want.ID())
		}
		if len(got.SubmodelElements()) != len(want.SubmodelElements()) {
			t.Errorf("Read() has %d elements, want %d", len(got.SubmodelElements()), len(want.SubmodelElements()))
		}
	})

	t.Run("not found", func(t *testing.T) {
		_, err := r.Read(ctx, "urn:sm:does-not-exist")
		if err == nil {
			t.Fatal("Read for a nonexistent submodel = nil error, want one wrapping pgx.ErrNoRows")
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("Read error = %v, want it to wrap pgx.ErrNoRows", err)
		}
	})
}
