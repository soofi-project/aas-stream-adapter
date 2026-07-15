//go:build integration

// Package mongo_test holds cross-adapter tests for the MongoDB sources. This
// file covers the MONGO_PRE_IMAGES toggle (#134): both the aas and the submodel
// adapter must leave changeStreamPreAndPostImages untouched when pre-images are
// disabled, so the write-path evaluation (#124) can measure what the pre-image
// capture actually costs inside the database.
package mongo_test

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// preImagesEnabled reports whether changeStreamPreAndPostImages is enabled on
// the collection, read back from the server via listCollections rather than
// inferred from the adapter's own state.
func preImagesEnabled(ctx context.Context, t *testing.T, db *mongo.Database, coll string) bool {
	t.Helper()

	cur, err := db.ListCollections(ctx, bson.M{"name": coll})
	if err != nil {
		t.Fatalf("listCollections: %v", err)
	}
	defer cur.Close(ctx)

	if !cur.Next(ctx) {
		// No collection at all means nothing was enabled on one.
		return false
	}
	var spec struct {
		Options struct {
			ChangeStreamPreAndPostImages struct {
				Enabled bool `bson:"enabled"`
			} `bson:"changeStreamPreAndPostImages"`
		} `bson:"options"`
	}
	if err := cur.Decode(&spec); err != nil {
		t.Fatalf("decode collection spec: %v", err)
	}
	return spec.Options.ChangeStreamPreAndPostImages.Enabled
}

func TestMongoAdapters_PreImageToggle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	// Each case gets its own database so the collection state of one cannot
	// leak into another.
	tests := []struct {
		name    string
		db      string
		disable bool
		want    bool
	}{
		{"enabled by default", "preimage-toggle-on", false, true},
		{"disabled via toggle", "preimage-toggle-off", true, false},
	}

	for _, tc := range tests {
		t.Run("aas/"+tc.name, func(t *testing.T) {
			a, err := aas.New(ctx, aas.Config{
				URI:              uri,
				DatabaseName:     tc.db + "-aas",
				CollectionName:   "aas-repo",
				DisablePreImages: tc.disable,
			})
			if err != nil {
				t.Fatalf("aas.New: %v", err)
			}
			t.Cleanup(func() { _ = a.Close() })

			got := preImagesEnabled(ctx, t, client.Database(tc.db+"-aas"), "aas-repo")
			if got != tc.want {
				t.Errorf("changeStreamPreAndPostImages enabled = %v, want %v", got, tc.want)
			}
		})

		t.Run("submodel/"+tc.name, func(t *testing.T) {
			a, err := submodel.New(ctx, submodel.Config{
				URI:              uri,
				DatabaseName:     tc.db + "-sm",
				CollectionName:   "submodel-repo",
				DisablePreImages: tc.disable,
			})
			if err != nil {
				t.Fatalf("submodel.New: %v", err)
			}
			t.Cleanup(func() { _ = a.Close() })

			got := preImagesEnabled(ctx, t, client.Database(tc.db+"-sm"), "submodel-repo")
			if got != tc.want {
				t.Errorf("changeStreamPreAndPostImages enabled = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestMongoSubmodel_WholeEntityStillSuppressesPreImages pins that the two flags
// stay independent: WholeEntityEvents is the bridge's index-maintainer
// requirement (#86) and suppresses pre-images on its own, without the
// evaluation's DisablePreImages knob being set.
func TestMongoSubmodel_WholeEntityStillSuppressesPreImages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	const db = "preimage-whole-entity"
	a, err := submodel.New(ctx, submodel.Config{
		URI:               uri,
		DatabaseName:      db,
		CollectionName:    "submodel-repo",
		WholeEntityEvents: true,
	})
	if err != nil {
		t.Fatalf("submodel.New: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })

	if preImagesEnabled(ctx, t, client.Database(db), "submodel-repo") {
		t.Error("whole-entity mode enabled changeStreamPreAndPostImages, want it left off")
	}
}
