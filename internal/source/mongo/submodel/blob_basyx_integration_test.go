//go:build integration

package submodel

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	mongoscanner "github.com/soofi-project/aas-stream-adapter/internal/source/mongo/scanner"
)

// The MongoDB submodel source rebuilds AAS JSON from the document BaSyx Java
// stores. These tests run against BaSyx Java itself, so they see its stored
// shape (Java enum names, Spring _class hints, a Blob's bytes as BSON Binary),
// which no handwritten document would show (walkthrough B5-F1/F2).

const allKindsID = "urn:mongo-parity:allkinds"

func ext(iri string) map[string]any {
	return map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": iri}}}
}

func mref(keys ...string) map[string]any {
	var ks []any
	for i := 0; i < len(keys); i += 2 {
		ks = append(ks, map[string]any{"type": keys[i], "value": keys[i+1]})
	}
	return map[string]any{"type": "ModelReference", "keys": ks}
}

func prop(id, vt, v string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": id, "valueType": vt, "value": v}
}

// allKindsSubmodel holds every submodel element kind, a Blob at top level
// and as an annotation, a qualifier whose free-text type spells an enum
// value, and a BasicEventElement.
func allKindsSubmodel() map[string]any {
	p := prop("PDate", "xs:dateTime", "2026-12-02T10:00:00Z")
	p["qualifiers"] = []any{
		map[string]any{"type": "property", "valueType": "xs:string", "value": "q1", "kind": "ConceptQualifier"},
		map[string]any{"type": "MyQualifier", "valueType": "xs:int", "value": "3", "valueId": ext("urn:q:value")},
	}
	p["description"] = []any{map[string]any{"language": "en", "text": "d"}}
	return map[string]any{
		"modelType": "Submodel", "id": allKindsID, "idShort": "AllKinds", "kind": "Instance",
		"semanticId":     ext("urn:mongo-parity:sem"),
		"administration": map[string]any{"version": "1", "revision": "2"},
		"submodelElements": []any{
			p,
			prop("PInt", "xs:int", "5"),
			map[string]any{"modelType": "Range", "idShort": "R", "valueType": "xs:double", "min": "1.5", "max": "2.5"},
			map[string]any{"modelType": "Blob", "idShort": "B", "contentType": "application/octet-stream", "value": "aGVsbG8="},
			map[string]any{"modelType": "File", "idShort": "F", "contentType": "text/plain", "value": "/aasx/f.txt"},
			map[string]any{"modelType": "MultiLanguageProperty", "idShort": "M", "value": []any{map[string]any{"language": "de", "text": "hallo"}}},
			map[string]any{"modelType": "ReferenceElement", "idShort": "RefE", "value": mref("Submodel", allKindsID, "Property", "PInt")},
			map[string]any{"modelType": "RelationshipElement", "idShort": "Rel", "first": mref("Submodel", allKindsID, "Property", "PInt"), "second": mref("Submodel", allKindsID, "Range", "R")},
			map[string]any{"modelType": "AnnotatedRelationshipElement", "idShort": "ARel",
				"first": mref("Submodel", allKindsID, "Property", "PInt"), "second": mref("Submodel", allKindsID, "Range", "R"),
				"annotations": []any{
					prop("Ann", "xs:string", "a"),
					map[string]any{"modelType": "Blob", "idShort": "AnnBlob", "contentType": "application/octet-stream", "value": "aGk="},
				}},
			map[string]any{"modelType": "Capability", "idShort": "Cap"},
			map[string]any{"modelType": "Operation", "idShort": "Op", "inputVariables": []any{map[string]any{"value": prop("In", "xs:int", "1")}}},
			map[string]any{"modelType": "Entity", "idShort": "E", "entityType": "SelfManagedEntity", "globalAssetId": "urn:asset:1",
				"statements": []any{prop("St", "xs:boolean", "true")}},
			map[string]any{"modelType": "SubmodelElementCollection", "idShort": "C", "value": []any{prop("Inner", "xs:string", "x")}},
			map[string]any{"modelType": "SubmodelElementList", "idShort": "L", "typeValueListElement": "Property", "valueTypeListElement": "xs:int",
				"value": []any{map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "7"}}},
			map[string]any{"modelType": "BasicEventElement", "idShort": "BEE", "observed": mref("Submodel", allKindsID),
				"direction": "output", "state": "on", "messageTopic": "t", "lastUpdate": "2026-12-02T10:00:00.000Z"},
		},
	}
}

type basyxJava struct {
	uri string
	api *itest.BasyxGoAPI
}

func startBasyxJava(ctx context.Context, t *testing.T) basyxJava {
	t.Helper()
	nw := itest.StartNetwork(ctx, t)
	uri := itest.StartMongoNetworked(ctx, t, nw)
	return basyxJava{uri: uri, api: itest.NewBasyxGoAPI(itest.StartBasyxEnvironment(ctx, t, nw))}
}

func (b basyxJava) storedDocument(ctx context.Context, t *testing.T, id string) bson.Raw {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(b.uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	raw, err := client.Database(itest.BasyxDatabase).Collection(itest.BasyxSubmodelCollection).
		FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Raw()
	if err != nil {
		t.Fatalf("read stored submodel %s: %v", id, err)
	}
	return raw
}

func (b basyxJava) restSubmodel(t *testing.T, id string) map[string]any {
	t.Helper()
	raw, err := b.api.GetSubmodel(id)
	if err != nil {
		t.Fatalf("GET submodel %s: %v", id, err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("REST json: %v", err)
	}
	return m
}

// asJSON serialises an SDK value the way the wire does.
func asJSON(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

func jsonDiff(path string, a, b any, out *[]string) {
	am, aok := a.(map[string]any)
	bm, bok := b.(map[string]any)
	if aok && bok {
		keys := map[string]bool{}
		for k := range am {
			keys[k] = true
		}
		for k := range bm {
			keys[k] = true
		}
		for k := range keys {
			jsonDiff(path+"."+k, am[k], bm[k], out)
		}
		return
	}
	as, aok := a.([]any)
	bs, bok := b.([]any)
	if aok && bok && len(as) == len(bs) {
		for i := range as {
			jsonDiff(fmt.Sprintf("%s[%d]", path, i), as[i], bs[i], out)
		}
		return
	}
	if !reflect.DeepEqual(a, b) {
		*out = append(*out, fmt.Sprintf("%s: REST %v, adapter %v", path, a, b))
	}
}

func wantSameAsREST(t *testing.T, rest, adapter any) {
	t.Helper()
	var diffs []string
	jsonDiff("", rest, adapter, &diffs)
	sort.Strings(diffs)
	for _, d := range diffs {
		t.Errorf("differs from REST at %s", d)
	}
}

// Every element kind as BaSyx Java stores it decodes to what its REST API
// returns: the MongoDB counterpart of PostgreSQL's TestAllKindsMatchREST.
// Also the startup scan finds the BEE in it, and the schema guard accepts it.
func TestAllKindsMatchRESTOnBasyxJava(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	b := startBasyxJava(ctx, t)
	if err := b.api.CreateSubmodel(allKindsSubmodel()); err != nil {
		t.Fatalf("create submodel: %v", err)
	}

	t.Run("decoded document matches REST", func(t *testing.T) {
		sm, err := decodeSubmodel(b.storedDocument(ctx, t, allKindsID))
		if err != nil {
			t.Fatalf("decodeSubmodel: %v", err)
		}
		j, err := jsonization.ToJsonable(sm)
		if err != nil {
			t.Fatalf("ToJsonable: %v", err)
		}
		wantSameAsREST(t, b.restSubmodel(t, allKindsID), asJSON(t, j))
	})

	// The schema guard samples a stored document; with this one as the only
	// document it must accept it, or the source refuses to start.
	t.Run("schema guard accepts it", func(t *testing.T) {
		src, err := New(ctx, Config{URI: b.uri, DatabaseName: itest.BasyxDatabase, CollectionName: itest.BasyxSubmodelCollection})
		if err != nil {
			t.Fatalf("submodel source refuses to start on a stored submodel with a Blob: %v", err)
		}
		_ = src.Close()
	})

	// A guard: the scanner never went through the SDK, so it found the BEE
	// before the decoder fix too.
	t.Run("scanner finds the BEE", func(t *testing.T) {
		s, err := mongoscanner.New(ctx, mongoscanner.Config{URI: b.uri, DatabaseName: itest.BasyxDatabase, CollectionName: itest.BasyxSubmodelCollection})
		if err != nil {
			t.Fatalf("scanner: %v", err)
		}
		found, _, err := s.Scan(ctx)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(found) != 1 || found[0].EventElementIDShortPath != "BEE" {
			t.Errorf("Scan = %+v, want the one BEE", found)
		}
	})
}

// A change to any element of a submodel that holds a Blob reaches the
// stream as an event whose element and post-image match REST. Before the decoder fix
// the SDK rejected the decoded document and the change was dropped.
func TestStreamEmitsChangesOfSubmodelWithBlob(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	b := startBasyxJava(ctx, t)
	// The collection must exist and hold a document the guard accepts
	// before the source starts.
	if err := b.api.CreateSubmodel(map[string]any{"modelType": "Submodel", "id": "urn:mongo-parity:seed", "idShort": "Seed"}); err != nil {
		t.Fatalf("create seed: %v", err)
	}

	src, err := New(ctx, Config{URI: b.uri, DatabaseName: itest.BasyxDatabase, CollectionName: itest.BasyxSubmodelCollection, AttachPostImage: true})
	if err != nil {
		t.Fatalf("submodel source: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	items, err := src.Start(ctx, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Warm the live tail: write until a write of ours comes through.
	itest.Eventually(t, 60*time.Second, func() error {
		id := fmt.Sprintf("urn:mongo-parity:warmup-%d", time.Now().UnixNano())
		if err := b.api.CreateSubmodel(map[string]any{"modelType": "Submodel", "id": id, "idShort": "Warmup"}); err != nil {
			return err
		}
		if _, ok := nextEvent(items, 3*time.Second, func(ev *event.SubmodelEvent) bool { return submodelIDOf(ev) == id }); !ok {
			return fmt.Errorf("warmup %s not seen", id)
		}
		return nil
	})

	if err := b.api.CreateSubmodel(allKindsSubmodel()); err != nil {
		t.Fatalf("create submodel: %v", err)
	}
	if _, ok := nextEvent(items, 30*time.Second, func(ev *event.SubmodelEvent) bool {
		return submodelIDOf(ev) == allKindsID && ev.Type == event.SmCreated
	}); !ok {
		t.Errorf("no SmCreated for the submodel with a Blob")
	}

	if err := b.api.PatchValue(allKindsID, "PInt", "6"); err != nil {
		t.Fatalf("patch PInt: %v", err)
	}
	ev, ok := nextEvent(items, 30*time.Second, func(ev *event.SubmodelEvent) bool {
		return ev.SubmodelID == allKindsID && ev.Type == event.SmeUpdated && ev.ElementIDShortPath == "PInt"
	})
	if !ok {
		t.Fatalf("no SmeUpdated for PInt in the submodel with a Blob")
	}
	rest := b.restSubmodel(t, allKindsID)
	el, err := jsonization.ToJsonable(ev.Element)
	if err != nil {
		t.Fatalf("ToJsonable element: %v", err)
	}
	wantSameAsREST(t, rest["submodelElements"].([]any)[1], asJSON(t, el))
	if ev.Submodel == nil {
		t.Fatalf("event carries no post-image")
	}
	post, err := jsonization.ToJsonable(ev.Submodel)
	if err != nil {
		t.Fatalf("ToJsonable post-image: %v", err)
	}
	wantSameAsREST(t, rest, asJSON(t, post))
}

// nextEvent reads items until a submodel event matches, or timeout.
func nextEvent(items <-chan mirror.StreamItem, timeout time.Duration, match func(*event.SubmodelEvent) bool) (*event.SubmodelEvent, bool) {
	deadline := time.After(timeout)
	for {
		select {
		case it, open := <-items:
			if !open {
				return nil, false
			}
			if ev, ok := it.Event.(*event.SubmodelEvent); ok && match(ev) {
				return ev, true
			}
		case <-deadline:
			return nil, false
		}
	}
}

// submodelIDOf is the event's submodel id: SubmodelID on element events, the
// carried submodel's id on whole-submodel events.
func submodelIDOf(ev *event.SubmodelEvent) string {
	if ev.SubmodelID != "" || ev.Submodel == nil {
		return ev.SubmodelID
	}
	return ev.Submodel.ID()
}
