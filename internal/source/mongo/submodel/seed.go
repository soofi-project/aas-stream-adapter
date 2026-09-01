package submodel

import (
	"context"
	"errors"
	"fmt"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// SeedReader is a live, uncached fetch-by-ID of a submodel's current
// committed state -- route.MaintainerConfig.SeedReader's MongoDB backend for
// the observed-subtree cache's cross-submodel seed read. It owns a dedicated
// client, mirroring the "each purpose gets its own connection" pattern already used
// by the maintainer source, the pipeline source and the BEE scanner. Unlike
// Adapter, it does not touch changeStreamPreAndPostImages -- a plain FindOne
// needs none of that.
type SeedReader struct {
	client *mongo.Client
	coll   *mongo.Collection
}

// NewSeedReader connects to MongoDB and returns a *SeedReader over the
// configured submodel collection. Close disconnects the client.
func NewSeedReader(ctx context.Context, cfg Config) (*SeedReader, error) {
	if cfg.URI == "" {
		return nil, errors.New("mongo/submodel: seed reader: Config.URI is required")
	}
	dbName, err := cdc.ResolveDatabaseName(cfg.URI, cfg.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("mongo/submodel: seed reader: %w", err)
	}
	collName := cfg.CollectionName
	if collName == "" {
		collName = DefaultCollectionName
	}

	client, err := mongo.Connect(options.Client().ApplyURI(cfg.URI))
	if err != nil {
		return nil, fmt.Errorf("mongo/submodel: seed reader: connect: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/submodel: seed reader: ping: %w", err)
	}

	return &SeedReader{
		client: client,
		coll:   client.Database(dbName).Collection(collName),
	}, nil
}

// Read fetches smID's current committed submodel document. Returns an error
// (wrapping mongo.ErrNoDocuments) if smID does not exist; callers treat every
// error uniformly as a soft failure.
func (r *SeedReader) Read(ctx context.Context, smID string) (aastypes.ISubmodel, error) {
	raw, err := r.coll.FindOne(ctx, bson.D{{Key: "_id", Value: smID}}).Raw()
	if err != nil {
		return nil, fmt.Errorf("mongo/submodel: seed reader: read %q: %w", smID, err)
	}
	return decodeSubmodel(raw)
}

// Close disconnects the client.
func (r *SeedReader) Close() error {
	return r.client.Disconnect(context.Background())
}
