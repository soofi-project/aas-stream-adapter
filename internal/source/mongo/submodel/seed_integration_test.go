//go:build integration

package submodel

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

const itestDatabase = "aas-itest"

// TestSeedReader_Read pins the fetch-by-ID round trip
// route.MaintainerConfig.SeedReader's MongoDB backend relies on (#187): a
// live NewSeedReader against a real database returns the inserted document
// decoded the same way the adapter's own change-stream path would.
func TestSeedReader_Read(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	defer client.Disconnect(context.Background())

	cfg := Config{URI: uri, DatabaseName: itestDatabase}
	coll := client.Database(itestDatabase).Collection(DefaultCollectionName)

	if _, err := coll.InsertOne(ctx, itest.SubmodelDoc(t, "urn:sm:seedtest")); err != nil {
		t.Fatalf("insert fixture: %v", err)
	}

	r, err := NewSeedReader(ctx, cfg)
	if err != nil {
		t.Fatalf("NewSeedReader: %v", err)
	}
	defer r.Close()

	t.Run("existing submodel", func(t *testing.T) {
		got, err := r.Read(ctx, "urn:sm:seedtest")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if got.ID() != "urn:sm:seedtest" {
			t.Errorf("Read().ID() = %q, want urn:sm:seedtest", got.ID())
		}
		if len(got.SubmodelElements()) != 1 {
			t.Errorf("Read() has %d elements, want 1", len(got.SubmodelElements()))
		}
	})

	t.Run("not found", func(t *testing.T) {
		_, err := r.Read(ctx, "urn:sm:does-not-exist")
		if err == nil {
			t.Fatal("Read for a nonexistent submodel = nil error, want one wrapping mongo.ErrNoDocuments")
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			t.Errorf("Read error = %v, want it to wrap mongo.ErrNoDocuments", err)
		}
	})
}
