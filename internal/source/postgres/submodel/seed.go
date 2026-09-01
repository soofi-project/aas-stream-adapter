package submodel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SeedReader is a live, uncached fetch-by-ID of a submodel's current
// committed state -- route.MaintainerConfig.SeedReader's PostgreSQL backend
// for ticket #187's cross-submodel cache seed read. It owns a dedicated
// connection pool (query-only, no replication/publication/slot setup, unlike
// Adapter), mirroring the "each purpose gets its own connection" pattern
// already used by the maintainer source, the pipeline source and the BEE
// scanner.
type SeedReader struct {
	pool *pgxpool.Pool
}

// NewSeedReader connects to PostgreSQL and returns a *SeedReader. Close
// releases the pool.
func NewSeedReader(ctx context.Context, uri string, logger *slog.Logger) (*SeedReader, error) {
	if uri == "" {
		return nil, errors.New("postgres/submodel: seed reader: URI is required")
	}
	pool, err := pgxpool.New(ctx, uri)
	if err != nil {
		return nil, fmt.Errorf("postgres/submodel: seed reader: create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres/submodel: seed reader: ping: %w", err)
	}
	return &SeedReader{pool: pool}, nil
}

// Read fetches smID's current committed submodel document, reusing
// readFullSubmodel with a nil overlay -- there is no in-flight WAL
// transaction to apply here, this is a coldpath seed read, not CDC
// reconstruction. Returns an error (wrapping pgx.ErrNoRows) if smID does not
// exist; callers treat every error uniformly as a soft failure.
func (r *SeedReader) Read(ctx context.Context, smID string) (aastypes.ISubmodel, error) {
	return readFullSubmodel(ctx, r.pool, smID, nil)
}

// Close releases the pool.
func (r *SeedReader) Close() error {
	r.pool.Close()
	return nil
}
