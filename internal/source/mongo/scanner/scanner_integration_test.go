//go:build integration

package scanner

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
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

const (
	itestDatabase   = "aas-itest"
	itestCollection = "submodel-service"
)

// TestScan_TokenSeedsChangeStream proves the scan-then-stream contract:
// the resume token returned by Scan is a []byte in the submodel adapter's
// checkpoint format and marks the pre-scan position, so a change arriving
// AFTER the scan is replayed when the change stream is opened from the token.
func TestScan_TokenSeedsChangeStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	coll := client.Database(itestDatabase).Collection(itestCollection)

	const (
		smWithBEE  = "https://example.com/sm/scan-1"
		smPostScan = "https://example.com/sm/post-scan"
	)
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smWithBEE, "Temperature", "events/temp")); err != nil {
		t.Fatalf("InsertOne pre-scan submodel: %v", err)
	}

	s, err := New(ctx, Config{URI: uri, DatabaseName: itestDatabase, CollectionName: itestCollection})
	if err != nil {
		t.Fatalf("scanner.New: %v", err)
	}

	elems, tok, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(elems) != 1 {
		t.Fatalf("Scan discovered %d elements, want 1", len(elems))
	}
	// The route index barrier is seeded from this (#290): without it a
	// restart after a barrier failure would time out on the replay again.
	if s.LastScanCommitID() == "" {
		t.Error("LastScanCommitID after Scan is empty, want the captured clusterTime")
	}
	if elems[0].SubmodelID != smWithBEE {
		t.Errorf("SubmodelID = %q, want %q", elems[0].SubmodelID, smWithBEE)
	}
	if elems[0].ObservedIDShortPath != "Temperature" {
		t.Errorf("ObservedIDShortPath = %q, want %q", elems[0].ObservedIDShortPath, "Temperature")
	}
	if elems[0].ObservedKind != "SubmodelElement" {
		t.Errorf("ObservedKind = %q, want %q", elems[0].ObservedKind, "SubmodelElement")
	}
	if elems[0].ObservedTargetID != smWithBEE {
		t.Errorf("ObservedTargetID = %q, want %q", elems[0].ObservedTargetID, smWithBEE)
	}
	if elems[0].MessageTopic != "events/temp" {
		t.Errorf("MessageTopic = %q, want %q", elems[0].MessageTopic, "events/temp")
	}

	tokBytes, ok := tok.([]byte)
	if !ok {
		t.Fatalf("Scan token is %T, want []byte in the adapter's checkpoint format", tok)
	}
	if len(tokBytes) == 0 {
		t.Fatal("Scan token is empty")
	}

	// This insert happens after the scan but before the stream is opened —
	// exactly the gap the resume token must close.
	if _, err := coll.InsertOne(ctx, itest.SubmodelDoc(t, smPostScan)); err != nil {
		t.Fatalf("InsertOne post-scan submodel: %v", err)
	}

	adapter, err := submodel.New(ctx, submodel.Config{
		URI:            uri,
		DatabaseName:   itestDatabase,
		CollectionName: itestCollection,
	})
	if err != nil {
		t.Fatalf("submodel.New: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })

	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	items, err := adapter.Start(streamCtx, mirror.Checkpoint(tokBytes))
	if err != nil {
		t.Fatalf("adapter.Start from scan token: %v", err)
	}

	for {
		select {
		case item, ok := <-items:
			if !ok {
				t.Fatal("stream closed before the post-scan insert was replayed")
			}
			sme, ok := item.Event.(*event.SubmodelEvent)
			if !ok || sme.Type != event.SmCreated || sme.Submodel == nil {
				continue
			}
			if sme.Submodel.ID() == smPostScan {
				return // replay reached the insert that happened during the gap
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for the post-scan insert to be replayed")
		}
	}
}

// TestScan_DiscoversNestedBEE covers nested discovery: a BasicEventElement nested
// inside a SubmodelElementCollection's `value` array is found by the startup
// scan, where an earlier aggregation (which unwound only top-level
// submodelElements) missed it. The stream side has always found nested BEEs via
// route.DiscoverFromSubmodel/sm.Descend; this test pins the scanner's
// agreement so the two paths never diverge again.
func TestScan_DiscoversNestedBEE(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	coll := client.Database(itestDatabase).Collection(itestCollection)

	const (
		smNested      = "https://example.com/sm/nested-bee"
		observedProp  = "Temperature"
		observedTopic = "events/nested"
	)
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithNestedBEEDoc(t, smNested, observedProp, observedTopic)); err != nil {
		t.Fatalf("InsertOne nested-BEE submodel: %v", err)
	}

	s, err := New(ctx, Config{URI: uri, DatabaseName: itestDatabase, CollectionName: itestCollection})
	if err != nil {
		t.Fatalf("scanner.New: %v", err)
	}

	elems, _, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(elems) != 1 {
		t.Fatalf("Scan discovered %d elements, want 1 (nested BEE)", len(elems))
	}
	if elems[0].SubmodelID != smNested {
		t.Errorf("SubmodelID = %q, want %q", elems[0].SubmodelID, smNested)
	}
	if elems[0].ObservedIDShortPath != observedProp {
		t.Errorf("ObservedIDShortPath = %q, want %q", elems[0].ObservedIDShortPath, observedProp)
	}
	if elems[0].ObservedKind != "SubmodelElement" {
		t.Errorf("ObservedKind = %q, want %q", elems[0].ObservedKind, "SubmodelElement")
	}
	if elems[0].ObservedTargetID != smNested {
		t.Errorf("ObservedTargetID = %q, want %q", elems[0].ObservedTargetID, smNested)
	}
	if elems[0].MessageTopic != observedTopic {
		t.Errorf("MessageTopic = %q, want %q", elems[0].MessageTopic, observedTopic)
	}
}

// BaSyx Java stores Direction and StateOfEvent as Java constant names
// ("INPUT", "OFF"). The scan must read them as the Part 1 literals, so an
// inactive BEE is recognised as inactive on the MongoDB path too.
func TestScan_ReadsJavaDirectionAndState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	coll := client.Database(itestDatabase).Collection(itestCollection)

	cases := map[string]struct {
		direction, state   string
		wantDir, wantState string
		wantActive         bool
	}{
		"https://example.com/sm/mode-out-on":  {"OUTPUT", "ON", "output", "on", true},
		"https://example.com/sm/mode-in-on":   {"INPUT", "ON", "input", "on", false},
		"https://example.com/sm/mode-out-off": {"OUTPUT", "OFF", "output", "off", false},
	}
	for smID, c := range cases {
		doc := itest.SubmodelWithBEEDoc(t, smID, "Temperature", "events/mode")
		setBEEField(t, doc, "direction", c.direction)
		setBEEField(t, doc, "state", c.state)
		if _, err := coll.InsertOne(ctx, doc); err != nil {
			t.Fatalf("InsertOne %s: %v", smID, err)
		}
	}

	s, err := New(ctx, Config{URI: uri, DatabaseName: itestDatabase, CollectionName: itestCollection})
	if err != nil {
		t.Fatalf("scanner.New: %v", err)
	}
	elems, _, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(elems) != len(cases) {
		t.Fatalf("Scan discovered %d elements, want %d", len(elems), len(cases))
	}
	for _, d := range elems {
		c := cases[d.SubmodelID]
		if d.Direction != c.wantDir || d.State != c.wantState || d.Active() != c.wantActive {
			t.Errorf("%s: got %q/%q active=%v, want %q/%q active=%v",
				d.SubmodelID, d.Direction, d.State, d.Active(), c.wantDir, c.wantState, c.wantActive)
		}
	}
}

// setBEEField overwrites key on the BasicEventElement among doc's top-level
// submodelElements.
func setBEEField(t *testing.T, doc bson.D, key, value string) {
	t.Helper()
	for _, top := range doc {
		if top.Key != "submodelElements" {
			continue
		}
		for _, el := range top.Value.(bson.A) {
			elem := el.(bson.D)
			isBEE := false
			for _, f := range elem {
				if f.Key == "_class" && strings.HasSuffix(f.Value.(string), "DefaultBasicEventElement") {
					isBEE = true
				}
			}
			if !isBEE {
				continue
			}
			for i := range elem {
				if elem[i].Key == key {
					elem[i].Value = value
					return
				}
			}
		}
	}
	t.Fatalf("no BasicEventElement field %q in doc", key)
}
