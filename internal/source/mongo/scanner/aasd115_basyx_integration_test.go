//go:build integration

package scanner

import (
	"context"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/route"
	scn "github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// AASd-115 on documents as BaSyx Java stores them: the startup scan and the
// live stream (cdc.DecodeDocument, the SDK, route.DiscoverFromSubmodel, as the
// submodel source decodes a change event) give a list item BEE without a
// semanticId of its own the list's semanticIdListElement, and nothing to the
// item of an inner list whose outer list has one. A handmade document would
// not show that BaSyx Java keeps semanticIdListElement under that name.
func TestScanAndStreamApplyAASd115OnBasyxJava(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	nw := itest.StartNetwork(ctx, t)
	uri := itest.StartMongoNetworked(ctx, t, nw)
	api := itest.NewBasyxGoAPI(itest.StartBasyxEnvironment(ctx, t, nw))

	const smID = "urn:aasd115:sm"
	ext := func(iri string) map[string]any {
		return map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": iri}}}
	}
	bee := func() map[string]any {
		return map[string]any{
			"modelType": "BasicEventElement",
			"observed":  map[string]any{"type": "ModelReference", "keys": []any{map[string]any{"type": "Submodel", "value": smID}}},
			"direction": "output", "state": "on", "messageTopic": "t",
		}
	}
	beeList := func(idShort, sem string, items ...any) map[string]any {
		l := map[string]any{"modelType": "SubmodelElementList", "typeValueListElement": "BasicEventElement", "value": items}
		if idShort != "" {
			l["idShort"] = idShort
		}
		if sem != "" {
			l["semanticIdListElement"] = ext(sem)
		}
		return l
	}
	outer := map[string]any{
		"modelType": "SubmodelElementList", "idShort": "Outer", "typeValueListElement": "SubmodelElementList",
		"semanticIdListElement": ext("urn:aasd115:outer"),
		"value":                 []any{beeList("", "", bee())},
	}
	if err := api.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": smID, "idShort": "AASd115",
		"submodelElements": []any{beeList("Hooks", "urn:aasd115:hooks", bee()), outer},
	}); err != nil {
		t.Fatalf("create submodel: %v", err)
	}

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	raw, err := client.Database(itest.BasyxDatabase).Collection(itest.BasyxSubmodelCollection).
		FindOne(ctx, bson.D{{Key: "_id", Value: smID}}).Raw()
	if err != nil {
		t.Fatalf("read the stored submodel: %v", err)
	}
	m, err := cdc.DecodeDocument(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	cdc.EnsureModelType(m, "Submodel")
	sm, err := jsonization.SubmodelFromJsonable(m)
	if err != nil {
		t.Fatalf("SDK: %v", err)
	}
	stream := route.DiscoverFromSubmodel(sm)

	s, err := New(ctx, Config{URI: uri, DatabaseName: itest.BasyxDatabase, CollectionName: itest.BasyxSubmodelCollection})
	if err != nil {
		t.Fatalf("scanner.New: %v", err)
	}
	scan, _, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	byPath := func(ds []scn.DiscoveredEventElement) map[string]scn.DiscoveredEventElement {
		out := map[string]scn.DiscoveredEventElement{}
		for _, d := range ds {
			out[d.EventElementIDShortPath] = d
		}
		return out
	}
	gotScan, gotStream := byPath(scan), byPath(stream)
	var paths []string
	for p := range gotScan {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	if want := []string{"Hooks[0]", "Outer[0][0]"}; !reflect.DeepEqual(paths, want) {
		t.Fatalf("scan discovered %v, want %v", paths, want)
	}
	for p, d := range gotScan {
		if !reflect.DeepEqual(d, gotStream[p]) {
			t.Errorf("%s: scan and stream disagree\nscan:   %+v\nstream: %+v", p, d, gotStream[p])
		}
	}
	if got, want := gotScan["Hooks[0]"].SemanticID, aasref.CanonicalReference(ext("urn:aasd115:hooks")); want == nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Hooks[0] semanticId %v, want the list's semanticIdListElement %v", got, want)
	}
	if got := gotScan["Outer[0][0]"].SemanticID; got != nil {
		t.Errorf("Outer[0][0] semanticId %v, want none (not a first-level child of Outer)", got)
	}
}
