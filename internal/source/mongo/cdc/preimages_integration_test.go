//go:build integration

package cdc_test

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// TestEnablePreImages_CollectionDoesNotExist reproduces the startup race: BaSyx creates
// its collections lazily on first write, so at adapter startup the target
// collection usually does not exist yet. EnablePreImages must still succeed
// (by creating the collection with changeStreamPreAndPostImages enabled)
// so that differential SME expansion activates regardless of startup order.
func TestEnablePreImages_CollectionDoesNotExist(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Disconnect(context.Background())

	db := client.Database("preimages-test")
	const collName = "lazy-collection"

	// Collection does not exist yet — this is the startup situation.
	if err := cdc.EnablePreImages(ctx, db, collName); err != nil {
		t.Fatalf("EnablePreImages on missing collection: %v", err)
	}

	// Idempotency: a second call (collection now exists) must also succeed.
	if err := cdc.EnablePreImages(ctx, db, collName); err != nil {
		t.Fatalf("EnablePreImages on existing collection: %v", err)
	}

	// Pre-images must actually flow: open a change stream with
	// fullDocumentBeforeChange and verify an update carries the pre-image.
	coll := db.Collection(collName)
	stream, err := coll.Watch(ctx, mongo.Pipeline{},
		options.ChangeStream().SetFullDocument(options.UpdateLookup).
			SetFullDocumentBeforeChange(options.WhenAvailable))
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	defer stream.Close(context.Background())

	if _, err := coll.InsertOne(ctx, bson.M{"_id": "doc1", "value": "before"}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := coll.UpdateOne(ctx, bson.M{"_id": "doc1"},
		bson.M{"$set": bson.M{"value": "after"}}); err != nil {
		t.Fatalf("update: %v", err)
	}

	for stream.Next(ctx) {
		ce, err := cdc.DecodeChangeEvent(stream.Current)
		if err != nil {
			t.Fatalf("decode change event: %v", err)
		}
		if ce.OperationType != "update" {
			continue
		}
		if len(ce.FullDocumentBeforeChange) == 0 {
			t.Fatal("update event has no pre-image; changeStreamPreAndPostImages not active")
		}
		var pre struct {
			Value string `bson:"value"`
		}
		if err := bson.Unmarshal(ce.FullDocumentBeforeChange, &pre); err != nil {
			t.Fatalf("unmarshal pre-image: %v", err)
		}
		if pre.Value != "before" {
			t.Fatalf("pre-image value = %q, want %q", pre.Value, "before")
		}
		return
	}
	t.Fatalf("stream ended without update event: %v", stream.Err())
}
