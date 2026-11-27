//go:build integration

package mongo_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// spanRecorder collects every recorded span.
type spanRecorder struct {
	mu    sync.Mutex
	spans []measure.Span
}

func (r *spanRecorder) RecordSpan(s measure.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = append(r.spans, s)
}

func (r *spanRecorder) byName(commitID string) map[measure.SpanName]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[measure.SpanName]int{}
	for _, s := range r.spans {
		if s.CommitID == commitID {
			out[s.Name]++
		}
	}
	return out
}

// nextItem receives the next item carrying an event.
func nextItem(t *testing.T, ch <-chan mirror.StreamItem) mirror.StreamItem {
	t.Helper()
	timeout := time.After(30 * time.Second)
	for {
		select {
		case it, ok := <-ch:
			if !ok {
				t.Fatal("adapter channel closed")
			}
			if it.CheckpointOnly || it.Event == nil {
				continue
			}
			return it
		case <-timeout:
			t.Fatal("timed out waiting for an event")
		}
	}
}

// A change whose document cannot be mapped is dropped with a log, and the
// stream goes on: the next valid change arrives as the next event, and its
// checkpoint is past the dropped change, so a restart does not stall on it.
func TestMongoAdaptersDropUnmappableChangeAndContinue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	cases := []struct {
		name, db, coll, modelType string
		start                     func(t *testing.T, db, coll string) (<-chan mirror.StreamItem, func() error)
	}{
		{"aas", "drop-aas", "aas-repo", "AssetAdministrationShell", func(t *testing.T, db, coll string) (<-chan mirror.StreamItem, func() error) {
			a, err := aas.New(ctx, aas.Config{URI: uri, DatabaseName: db, CollectionName: coll, Logger: discardLogger()})
			if err != nil {
				t.Fatalf("aas.New: %v", err)
			}
			ch, err := a.Start(ctx, nil)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			return ch, a.Close
		}},
		{"submodel", "drop-sm", "submodel-repo", "Submodel", func(t *testing.T, db, coll string) (<-chan mirror.StreamItem, func() error) {
			a, err := submodel.New(ctx, submodel.Config{URI: uri, DatabaseName: db, CollectionName: coll, Logger: discardLogger()})
			if err != nil {
				t.Fatalf("submodel.New: %v", err)
			}
			ch, err := a.Start(ctx, nil)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			return ch, a.Close
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ch, closeFn := tc.start(t, tc.db, tc.coll)
			t.Cleanup(func() { _ = closeFn() })
			coll := client.Database(tc.db).Collection(tc.coll)

			// submodelElements / assetInformation of the wrong BSON type: the
			// document cannot be decoded into the metamodel.
			bad := bson.M{"_id": "urn:bad", "id": "urn:bad", "modelType": tc.modelType,
				"submodelElements": "not-a-list", "assetInformation": "not-an-object"}
			if _, err := coll.InsertOne(ctx, bad); err != nil {
				t.Fatalf("insert bad: %v", err)
			}
			good := bson.M{"_id": "urn:good", "id": "urn:good", "idShort": "Good", "modelType": tc.modelType}
			if tc.modelType == "AssetAdministrationShell" {
				good["assetInformation"] = bson.M{"assetKind": "Instance", "globalAssetId": "urn:asset"}
			}
			if _, err := coll.InsertOne(ctx, good); err != nil {
				t.Fatalf("insert good: %v", err)
			}

			it := nextItem(t, ch)
			var id string
			switch e := it.Event.(type) {
			case *event.AasEvent:
				id = e.AAS.ID()
			case *event.SubmodelEvent:
				id = e.Submodel.ID()
			}
			if id != "urn:good" {
				t.Fatalf("first event is about %q, want urn:good (the bad change must be dropped)", id)
			}
			if len(it.Checkpoint) == 0 || it.MoreInCommit {
				t.Errorf("good item = %+v, want a resume token ending its commit", it)
			}
		})
	}
}

// In measurement mode the submodel adapter records the receive, reconstruct
// and handoff spans of every change, joined by the change's CommitID.
func TestMongoSubmodelAdapterRecordsSpans(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	rec := &spanRecorder{}
	a, err := submodel.New(ctx, submodel.Config{
		URI: uri, DatabaseName: "spans", CollectionName: "submodel-repo",
		Logger: discardLogger(), Metrics: rec,
	})
	if err != nil {
		t.Fatalf("submodel.New: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	ch, err := a.Start(ctx, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	doc := bson.M{"_id": "urn:sm:spans", "id": "urn:sm:spans", "idShort": "S", "modelType": "Submodel"}
	if _, err := client.Database("spans").Collection("submodel-repo").InsertOne(ctx, doc); err != nil {
		t.Fatalf("insert: %v", err)
	}
	it := nextItem(t, ch)

	want := []measure.SpanName{measure.SpanReceive, measure.SpanReconstruct, measure.SpanHandoff}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := rec.byName(it.CommitID)
		ok := true
		for _, n := range want {
			if got[n] != 1 {
				ok = false
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("spans for commit %s = %v, want one each of %v", it.CommitID, got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, s := range rec.spans {
		if s.Source != submodel.SourceName || s.CommitTime.IsZero() || s.End.Before(s.Begin) {
			t.Errorf("span %+v: want source %s, a commit time and End >= Begin", s, submodel.SourceName)
		}
	}
}
