//go:build integration

package mongo_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
)

// MongoDB expires change-stream pre-images by TTL, independent of whether any
// reader has consumed them. An adapter that was down longer than the
// retention then finds update events whose recorded image is gone. The source
// must stop, loudly, instead of dropping the event or reading the document
// back: a read-back would return the state of now and publish a value the
// commit never had.
//
// The scenario is the real one: record a resume position, write twice while no
// adapter runs, let the retention lapse, then resume. The test waits a few
// seconds after config.system.preimages reads empty before resuming: for
// well under a second after that the server can still serve the recorded
// image (it then delivers the correct commit values, never a read-back), and
// resuming inside that window is not the scenario under test.
func TestMongoPreImageExpiryHaltsTheSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	const dbName, collName = "preimg-expiry", "aas-repo"
	db := client.Database(dbName)

	// New enables pre-images and creates the collection; no adapter runs yet.
	a, err := aas.New(ctx, aas.Config{URI: uri, DatabaseName: dbName, CollectionName: collName, Logger: discardLogger()})
	if err != nil {
		t.Fatalf("aas.New: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	coll := db.Collection(collName)

	// Resume position taken before the writes.
	probe, err := coll.Watch(ctx, mongo.Pipeline{})
	if err != nil {
		t.Fatalf("open probe stream: %v", err)
	}
	checkpoint := mirror.Checkpoint(probe.ResumeToken())
	_ = probe.Close(ctx)

	const id = "urn:test:expiry"
	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, id)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	for _, v := range []string{"changed1", "changed2"} {
		if _, err := coll.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{"idShort": v}}); err != nil {
			t.Fatalf("update: %v", err)
		}
	}

	// Shorten the server-wide retention, then wait until the recorded images are gone.
	if err := client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "setClusterParameter", Value: bson.D{{Key: "changeStreamOptions", Value: bson.D{
			{Key: "preAndPostImages", Value: bson.D{{Key: "expireAfterSeconds", Value: int64(1)}}},
		}}}},
	}).Err(); err != nil {
		t.Fatalf("setClusterParameter: %v", err)
	}
	itest.Eventually(t, 2*time.Minute, func() error {
		n, err := client.Database("config").Collection("system.preimages").CountDocuments(ctx, bson.M{})
		if err != nil {
			return err
		}
		if n != 0 {
			return errNotExpired
		}
		return nil
	})

	// Settling time, see the comment above the test.
	time.Sleep(3 * time.Second)

	ch, err := a.Start(ctx, checkpoint)
	if err != nil {
		// The server refuses to open the stream; mirror.Run returns this error
		// and the process exits non-zero.
		if !strings.Contains(err.Error(), "pre-image") {
			t.Fatalf("Start failed, but not on the missing pre-image: %v", err)
		}
		return
	}

	// If opening succeeded, the error may arrive on the first read instead: the
	// channel must close without delivering an update event, which the pipeline
	// turns into ErrSourceTerminated and a non-zero exit.
	timeout := time.After(30 * time.Second)
	for {
		select {
		case it, ok := <-ch:
			if !ok {
				return
			}
			if ae, isAAS := it.Event.(*event.AasEvent); isAAS && ae.Type == event.AasUpdated {
				t.Fatalf("source delivered an update after its pre-image expired (idShort %q); it must stop instead", *ae.AAS.IDShort())
			}
		case <-timeout:
			t.Fatal("source neither stopped nor failed within 30s of resuming over expired images")
		}
	}
}

type constErr string

func (e constErr) Error() string { return string(e) }

const errNotExpired = constErr("pre-images not yet expired")
