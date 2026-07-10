//go:build integration

package route

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	checkpointfile "github.com/soofi-project/aas-stream-adapter/internal/checkpoint/file"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	mongoscanner "github.com/soofi-project/aas-stream-adapter/internal/source/mongo/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

const (
	itestDatabase   = "aas-itest"
	itestCollection = "submodel-service"
)

// maintainerHarness bundles a running Maintainer with its collaborators so a
// test can assert on the index and simulate a crash/restart.
type maintainerHarness struct {
	index  *Index
	errCh  <-chan error
	cancel context.CancelFunc
}

// startMaintainer wires the real MongoDB scanner + submodel adapter + file
// checkpoint store into a Maintainer, runs it, and waits for readiness.
func startMaintainer(ctx context.Context, t *testing.T, uri, checkpointPath string) *maintainerHarness {
	t.Helper()

	sc, err := mongoscanner.New(ctx, mongoscanner.Config{
		URI:            uri,
		DatabaseName:   itestDatabase,
		CollectionName: itestCollection,
	})
	if err != nil {
		t.Fatalf("mongoscanner.New: %v", err)
	}

	source, err := submodel.New(ctx, submodel.Config{
		URI:            uri,
		DatabaseName:   itestDatabase,
		CollectionName: itestCollection,
		// The maintainer needs the full submodel on every change (#86); see
		// wiring.NewWholeEntitySubmodelSource.
		WholeEntityEvents: true,
	})
	if err != nil {
		t.Fatalf("submodel.New: %v", err)
	}
	t.Cleanup(func() { _ = source.Close() })

	store, err := checkpointfile.New(checkpointPath)
	if err != nil {
		t.Fatalf("checkpointfile.New: %v", err)
	}

	index := NewIndex()
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc,
		Source:  source,
		Store:   store,
		Index:   index,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	errCh := runMaintainer(runCtx, m)
	awaitReady(t, m, errCh)

	return &maintainerHarness{index: index, errCh: errCh, cancel: cancel}
}

// stop cancels the maintainer and waits for Run to return.
func (h *maintainerHarness) stop(t *testing.T) {
	t.Helper()
	h.cancel()
	select {
	case err := <-h.errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for maintainer to stop")
	}
}

func connectColl(ctx context.Context, t *testing.T, uri string) *mongo.Collection {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client.Database(itestDatabase).Collection(itestCollection)
}

// TestMaintainer_MongoEndToEnd proves the full component against a real
// MongoDB: scan-built index at startup, then live add / replace / delete of
// BasicEventElements converging into the index via the change stream.
func TestMaintainer_MongoEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)
	coll := connectColl(ctx, t, uri)

	const (
		smA       = "https://example.com/sm/e2e-a"
		smB       = "https://example.com/sm/e2e-b"
		smNested  = "https://example.com/sm/e2e-nested"
		nestedObs = "Humidity"
	)
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smA, "Temperature", "events/a")); err != nil {
		t.Fatalf("InsertOne %s: %v", smA, err)
	}
	// Pre-#101 the scanner's aggregation unwound only top-level
	// submodelElements, so this nested BEE was invisible to the startup scan
	// (its registration only appeared once the submodel was next updated).
	// Seeding it pre-scan proves the scan now descends the full SME tree.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithNestedBEEDoc(t, smNested, nestedObs, "events/nested")); err != nil {
		t.Fatalf("InsertOne %s: %v", smNested, err)
	}

	h := startMaintainer(ctx, t, uri, filepath.Join(t.TempDir(), "checkpoint"))

	// Startup: the scanned BEEs are in the index once Ready fires — the
	// top-level one (regression) and the nested one (#101).
	assertTopics(t, h.index.Lookup(smA, "Temperature"), "events/a")
	// Ancestor matching applies to scanned registrations, too.
	assertTopics(t, h.index.Lookup(smA, "Temperature.SubPath"), "events/a")
	assertTopics(t, h.index.Lookup(smNested, nestedObs), "events/nested")

	// Live add: a new submodel with a BEE appears in the index.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smB, "Pressure", "events/b")); err != nil {
		t.Fatalf("InsertOne %s: %v", smB, err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		if len(h.index.Lookup(smB, "Pressure")) != 1 {
			return fmt.Errorf("BEE of %s not indexed yet", smB)
		}
		return nil
	})

	// Live remove: replacing smA with a BEE-free document drops its entry.
	if _, err := coll.ReplaceOne(ctx, bson.D{{Key: "_id", Value: smA}}, itest.SubmodelDoc(t, smA)); err != nil {
		t.Fatalf("ReplaceOne %s: %v", smA, err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		if len(h.index.Lookup(smA, "Temperature")) != 0 {
			return fmt.Errorf("BEE of %s still indexed after replace", smA)
		}
		return nil
	})

	// Live delete: removing smB drops its registrations.
	if _, err := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: smB}}); err != nil {
		t.Fatalf("DeleteOne %s: %v", smB, err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		if len(h.index.LookupSubmodel(smB)) != 0 {
			return fmt.Errorf("registrations of %s still indexed after delete", smB)
		}
		return nil
	})

	h.stop(t)
}

// TestMaintainer_RestartRecovery proves restart behaviour: the checkpoint is
// persisted to disk while running, a BEE created during downtime is picked up
// by the restart rescan, and the stream resumes from the persisted token.
func TestMaintainer_RestartRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)
	coll := connectColl(ctx, t, uri)
	checkpointPath := filepath.Join(t.TempDir(), "checkpoint")

	const (
		smA = "https://example.com/sm/restart-a"
		smB = "https://example.com/sm/restart-b"
		smC = "https://example.com/sm/restart-c"
		smD = "https://example.com/sm/restart-d"
	)
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smA, "Temperature", "events/a")); err != nil {
		t.Fatalf("InsertOne %s: %v", smA, err)
	}

	// First run: process at least one stream event so a checkpoint lands on disk.
	h1 := startMaintainer(ctx, t, uri, checkpointPath)
	if _, err := coll.InsertOne(ctx, itest.SubmodelDoc(t, smB)); err != nil {
		t.Fatalf("InsertOne %s: %v", smB, err)
	}
	store, err := checkpointfile.New(checkpointPath)
	if err != nil {
		t.Fatalf("checkpointfile.New: %v", err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		cp, err := store.Load(ctx)
		if err != nil {
			return err
		}
		if len(cp) == 0 {
			return errors.New("no checkpoint persisted yet")
		}
		return nil
	})
	h1.stop(t)

	// Downtime: a new BEE appears while no maintainer is running.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smC, "Humidity", "events/c")); err != nil {
		t.Fatalf("InsertOne %s: %v", smC, err)
	}

	// Restart with the same checkpoint path: the rescan finds the downtime
	// BEE, and opening the stream from the persisted token must not fail.
	h2 := startMaintainer(ctx, t, uri, checkpointPath)
	assertTopics(t, h2.index.Lookup(smA, "Temperature"), "events/a")
	assertTopics(t, h2.index.Lookup(smC, "Humidity"), "events/c")

	// The resumed stream is live: a post-restart change converges.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smD, "Flow", "events/d")); err != nil {
		t.Fatalf("InsertOne %s: %v", smD, err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		if len(h2.index.Lookup(smD, "Flow")) != 1 {
			return fmt.Errorf("BEE of %s not indexed yet", smD)
		}
		return nil
	})

	h2.stop(t)
}
