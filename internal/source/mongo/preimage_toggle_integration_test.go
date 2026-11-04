//go:build integration

// Package mongo_test holds cross-adapter tests for the MongoDB sources. This
// file covers the measurement-only EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES switch, which the write-path
// evaluation needs in order to measure what change-stream pre-image
// capture costs the AAS service's own writes.
//
// Every case shares one MongoDB container and isolates itself by database name
// instead — starting a container per case is what makes the integration suite
// fall over under container load on the Rancher/WSL host (see the development notes).
package mongo_test

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// preImagesEnabled reports whether changeStreamPreAndPostImages is enabled on
// the collection, read back from the server rather than inferred from the
// adapter's own state.
func preImagesEnabled(ctx context.Context, t *testing.T, db *mongo.Database, coll string) bool {
	t.Helper()

	cur, err := db.ListCollections(ctx, bson.M{"name": coll})
	if err != nil {
		t.Fatalf("listCollections: %v", err)
	}
	defer cur.Close(ctx)

	if !cur.Next(ctx) {
		return false // no collection, so nothing is enabled on one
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

// discardLogger keeps the adapters' log output out of test output.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// nextEvent receives the next real event from an adapter channel, skipping
// checkpoint-only items, and fails the test if none arrives in time. A timeout
// here means the event was dropped (or never produced) rather than late — the
// regression this file guards against is silent drops.
func nextEvent(t *testing.T, ch <-chan mirror.StreamItem) event.Event {
	t.Helper()
	timeout := time.After(30 * time.Second)
	for {
		select {
		case it, ok := <-ch:
			if !ok {
				t.Fatal("adapter channel closed before the expected event arrived")
			}
			if it.CheckpointOnly || it.Event == nil {
				continue
			}
			return it.Event
		case <-timeout:
			t.Fatal("timed out waiting for the event — it was dropped instead of published")
		}
	}
}

func TestMongoPreImageToggle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	// dbFor gives each case its own database, so one case's collection state
	// cannot leak into another's. Hashed rather than derived verbatim from the
	// subtest path: MongoDB caps database names at 63 characters and these
	// nest well past that.
	dbFor := func(t *testing.T) string {
		t.Helper()
		h := fnv.New32a()
		_, _ = h.Write([]byte(t.Name()))
		return fmt.Sprintf("preimg-%08x", h.Sum32())
	}

	// seedPreImagesOn puts the collection into the state a previous
	// pre-images-on run would leave behind.
	seedPreImagesOn := func(t *testing.T, db, coll string) {
		t.Helper()
		if err := cdc.EnablePreImages(ctx, client.Database(db), coll); err != nil {
			t.Fatalf("seed pre-images: %v", err)
		}
	}

	t.Run("Adapters", func(t *testing.T) {
		tests := []struct {
			name    string
			disable bool
			want    bool
		}{
			{"enabled by default", false, true},
			{"disabled via toggle", true, false},
		}

		for _, tc := range tests {
			t.Run("aas/"+tc.name, func(t *testing.T) {
				db := dbFor(t)
				a, err := aas.New(ctx, aas.Config{
					URI: uri, DatabaseName: db, CollectionName: "aas-repo",
					Logger: discardLogger(), LossyNoPreImages: tc.disable,
				})
				if err != nil {
					t.Fatalf("aas.New: %v", err)
				}
				t.Cleanup(func() { _ = a.Close() })

				if got := preImagesEnabled(ctx, t, client.Database(db), "aas-repo"); got != tc.want {
					t.Errorf("changeStreamPreAndPostImages enabled = %v, want %v", got, tc.want)
				}
			})

			t.Run("conceptdescription/"+tc.name, func(t *testing.T) {
				db := dbFor(t)
				a, err := conceptdescription.New(ctx, conceptdescription.Config{
					URI: uri, DatabaseName: db, CollectionName: "cd-repo",
					Logger: discardLogger(), LossyNoPreImages: tc.disable,
				})
				if err != nil {
					t.Fatalf("conceptdescription.New: %v", err)
				}
				t.Cleanup(func() { _ = a.Close() })

				if got := preImagesEnabled(ctx, t, client.Database(db), "cd-repo"); got != tc.want {
					t.Errorf("changeStreamPreAndPostImages enabled = %v, want %v", got, tc.want)
				}
			})

			t.Run("submodel/"+tc.name, func(t *testing.T) {
				db := dbFor(t)
				a, err := submodel.New(ctx, submodel.Config{
					URI: uri, DatabaseName: db, CollectionName: "submodel-repo",
					Logger: discardLogger(), LossyNoPreImages: tc.disable,
				})
				if err != nil {
					t.Fatalf("submodel.New: %v", err)
				}
				t.Cleanup(func() { _ = a.Close() })

				if got := preImagesEnabled(ctx, t, client.Database(db), "submodel-repo"); got != tc.want {
					t.Errorf("changeStreamPreAndPostImages enabled = %v, want %v", got, tc.want)
				}
			})
		}
	})

	// fullDocument mode regression: an update must still produce an event
	// in every pre-image configuration. A recorded post-image only exists
	// on a collection with pre-images enabled, and the mapping drops events with
	// an empty fullDocument — so the pre-images-off (measurement-only)
	// configuration keeps the fetch-time UpdateLookup. Whichever mode is chosen, the update event must
	// reach the channel; a silent drop is exactly the regression this guards
	// against.
	t.Run("UpdateEventsFlow", func(t *testing.T) {
		tests := []struct {
			name    string
			disable bool
		}{
			{"pre-images on", false},
			{"pre-images off", true},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db := dbFor(t)
				a, err := submodel.New(ctx, submodel.Config{
					URI: uri, DatabaseName: db, CollectionName: "submodel-repo",
					Logger: discardLogger(), LossyNoPreImages: tc.disable,
				})
				if err != nil {
					t.Fatalf("submodel.New: %v", err)
				}
				t.Cleanup(func() { _ = a.Close() })

				ch, err := a.Start(ctx, nil)
				if err != nil {
					t.Fatalf("Start: %v", err)
				}

				coll := client.Database(db).Collection("submodel-repo")
				smID := "https://example.com/sm/flow-" + t.Name()
				doc := bson.M{
					"_id":       smID,
					"id":        smID,
					"idShort":   "FlowProbe",
					"modelType": "Submodel",
					"submodelElements": bson.A{
						bson.M{"modelType": "Property", "idShort": "P", "valueType": "xs:int", "value": "1"},
					},
				}
				if _, err := coll.InsertOne(ctx, doc); err != nil {
					t.Fatalf("insert probe submodel: %v", err)
				}
				created := nextEvent(t, ch)
				if se, ok := created.(*event.SubmodelEvent); !ok || se.Type != event.SmCreated {
					t.Fatalf("first event = %#v, want a SubmodelEvent SmCreated", created)
				}

				if _, err := coll.UpdateByID(ctx, smID, bson.M{"$set": bson.M{"submodelElements.0.value": "2"}}); err != nil {
					t.Fatalf("update probe value: %v", err)
				}
				updated := nextEvent(t, ch)
				se, ok := updated.(*event.SubmodelEvent)
				if !ok {
					t.Fatalf("update event = %#v, want a SubmodelEvent", updated)
				}
				// Pre-images on: differential SmeUpdated. Pre-images off: the
				// whole-entity SmUpdated fallback. Either proves the event flowed.
				if se.Type != event.SmeUpdated && se.Type != event.SmUpdated {
					t.Fatalf("update event type = %v, want SmeUpdated or SmUpdated", se.Type)
				}
			})
		}
	})

	// "off" must turn pre-images off, not merely decline to turn them on.
	// changeStreamPreAndPostImages is a persistent collection option and the
	// engine writes pre-images at write time whether or not a change stream is
	// open. So on a collection a previous run left enabled — e.g. a Mongo
	// volume reused to avoid re-seeding the evaluation's 40k-shell dataset — a
	// passive "off" would still pay the full pre-image cost, and the write-path
	// evaluation's C2a would silently measure C2b.
	t.Run("OffIsAuthoritative", func(t *testing.T) {
		t.Run("aas", func(t *testing.T) {
			db := dbFor(t)
			seedPreImagesOn(t, db, "aas-repo")

			a, err := aas.New(ctx, aas.Config{
				URI: uri, DatabaseName: db, CollectionName: "aas-repo",
				Logger: discardLogger(), LossyNoPreImages: true,
			})
			if err != nil {
				t.Fatalf("aas.New: %v", err)
			}
			t.Cleanup(func() { _ = a.Close() })

			if preImagesEnabled(ctx, t, client.Database(db), "aas-repo") {
				t.Error("pre-images still enabled after LossyNoPreImages; off must be authoritative, not passive")
			}
		})

		t.Run("submodel", func(t *testing.T) {
			db := dbFor(t)
			seedPreImagesOn(t, db, "submodel-repo")

			a, err := submodel.New(ctx, submodel.Config{
				URI: uri, DatabaseName: db, CollectionName: "submodel-repo",
				Logger: discardLogger(), LossyNoPreImages: true,
			})
			if err != nil {
				t.Fatalf("submodel.New: %v", err)
			}
			t.Cleanup(func() { _ = a.Close() })

			if preImagesEnabled(ctx, t, client.Database(db), "submodel-repo") {
				t.Error("pre-images still enabled after LossyNoPreImages; off must be authoritative, not passive")
			}
		})
	})

	// The config -> wiring -> adapter seam is the entire point of the toggle,
	// and the direct-Config cases above step over it. Dropping the
	// LossyNoPreImages threading in wiring.newMongoSource would leave every
	// other test green while EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=true silently reverted to
	// on — and a wrong benchmark number does not announce itself the way a
	// crash does.
	t.Run("Wiring", func(t *testing.T) {
		tests := []struct {
			name   string
			lossy  bool
			entity config.SourceEntity
			coll   string
			want   bool
		}{
			{"aas on", false, config.EntityAAS, "aas-repo", true},
			{"aas off", true, config.EntityAAS, "aas-repo", false},
			{"submodel on", false, config.EntitySubmodel, "submodel-repo", true},
			{"submodel off", true, config.EntitySubmodel, "submodel-repo", false},
			{"conceptdescription on", false, config.EntityConceptDescription, "cd-repo", true},
			{"conceptdescription off", true, config.EntityConceptDescription, "cd-repo", false},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db := dbFor(t)
				// Seed the option on, so "off" has something to actually turn
				// off and cannot pass just because nothing ran.
				seedPreImagesOn(t, db, tc.coll)

				srcCfg := config.SourceConfig{
					Type:                           config.SourceMongoDB,
					Entity:                         tc.entity,
					URI:                            uri,
					Database:                       db,
					EvaluationOnlyLossyNoPreImages: tc.lossy,
				}
				switch tc.entity {
				case config.EntityAAS:
					srcCfg.AASCollection = tc.coll
				case config.EntitySubmodel:
					srcCfg.SMCollection = tc.coll
				case config.EntityConceptDescription:
					srcCfg.CDCollection = tc.coll
				}
				src, err := wiring.NewSource(ctx, srcCfg, discardLogger(), nil)
				if err != nil {
					t.Fatalf("wiring.NewSource: %v", err)
				}
				// NewSource returns mirror.SourceAdapter, which has no Close;
				// the concrete Mongo adapters own a client to release.
				if c, ok := src.(io.Closer); ok {
					t.Cleanup(func() { _ = c.Close() })
				}

				if got := preImagesEnabled(ctx, t, client.Database(db), tc.coll); got != tc.want {
					t.Errorf("pre-images enabled = %v, want %v for EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=%v", got, tc.want, tc.lossy)
				}
			})
		}
	})

	// WholeEntityEvents must neither enable nor disable pre-images. The bridge
	// runs a whole-entity maintainer source alongside a differential pipeline
	// source on the *same* submodel collection (cmd/bridge), so a maintainer
	// that disabled pre-images would switch them off underneath its own
	// sibling. This is the concrete reason the two flags must stay distinct.
	t.Run("WholeEntityLeavesPreImagesUntouched", func(t *testing.T) {
		db := dbFor(t)
		seedPreImagesOn(t, db, "submodel-repo") // the sibling pipeline depends on these

		a, err := submodel.New(ctx, submodel.Config{
			URI: uri, DatabaseName: db, CollectionName: "submodel-repo",
			Logger: discardLogger(), WholeEntityEvents: true,
		})
		if err != nil {
			t.Fatalf("submodel.New: %v", err)
		}
		t.Cleanup(func() { _ = a.Close() })

		if !preImagesEnabled(ctx, t, client.Database(db), "submodel-repo") {
			t.Error("whole-entity mode disabled pre-images the sibling pipeline source depends on")
		}
	})

	// ...and on a collection with no pre-images, whole-entity mode must not
	// enable them either.
	t.Run("WholeEntityDoesNotEnablePreImages", func(t *testing.T) {
		db := dbFor(t)
		a, err := submodel.New(ctx, submodel.Config{
			URI: uri, DatabaseName: db, CollectionName: "submodel-repo",
			Logger: discardLogger(), WholeEntityEvents: true,
		})
		if err != nil {
			t.Fatalf("submodel.New: %v", err)
		}
		t.Cleanup(func() { _ = a.Close() })

		if preImagesEnabled(ctx, t, client.Database(db), "submodel-repo") {
			t.Error("whole-entity mode enabled changeStreamPreAndPostImages, want it left off")
		}
	})
}
