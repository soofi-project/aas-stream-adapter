//go:build integration

package mongo_test

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// tempOf returns the value of the top-level property Temp in sm.
func tempOf(t *testing.T, sm aastypes.ISubmodel) string {
	t.Helper()
	for _, el := range sm.SubmodelElements() {
		if p, ok := el.(aastypes.IProperty); ok && p.IDShort() != nil && *p.IDShort() == "Temp" && p.Value() != nil {
			return *p.Value()
		}
	}
	t.Fatalf("post-image of %s has no Temp", sm.ID())
	return ""
}

// With AttachPostImage, each element event carries the submodel as its own
// change left it, read from the change stream's post-image: two updates
// written back to back, both committed before the first is read, still yield
// one event per update with that update's value, not the later one.
func TestMongoSubmodelAttachesPostImagePerChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	uri := itest.StartMongo(ctx, t)
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	const db, collName, id = "postimage-sm", "submodel-repo", "urn:postimage:sm"
	a, err := submodel.New(ctx, submodel.Config{URI: uri, DatabaseName: db, CollectionName: collName,
		Logger: discardLogger(), AttachPostImage: true})
	if err != nil {
		t.Fatalf("submodel.New: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	ch, err := a.Start(ctx, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	coll := client.Database(db).Collection(collName)

	prop := func(idShort, v string) bson.M {
		return bson.M{"modelType": "Property", "idShort": idShort, "valueType": "xs:string", "value": v}
	}
	doc := bson.M{"_id": id, "id": id, "idShort": "PostImage", "modelType": "Submodel",
		"submodelElements": bson.A{prop("Temp", "1"), prop("Other", "x")}}
	if _, err := coll.InsertOne(ctx, doc); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if ev := nextItem(t, ch).Event.(*event.SubmodelEvent); ev.Type != event.SmCreated {
		t.Fatalf("first event %s, want SM_CREATED", ev.ChangeType())
	}
	// Both updates are committed before the first event is read.
	for _, v := range []string{"2", "3"} {
		if _, err := coll.UpdateOne(ctx, bson.M{"_id": id},
			bson.M{"$set": bson.M{"submodelElements.0.value": v}}); err != nil {
			t.Fatalf("update %s: %v", v, err)
		}
	}
	for _, want := range []string{"2", "3"} {
		ev := nextItem(t, ch).Event.(*event.SubmodelEvent)
		if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "Temp" {
			t.Fatalf("event %s %s, want SME_UPDATED Temp", ev.ChangeType(), ev.ElementIDShortPath)
		}
		if ev.Submodel == nil {
			t.Fatalf("Temp=%s: no post-image attached", want)
		}
		if got := tempOf(t, ev.Submodel); got != want {
			t.Errorf("update to %s carries a post-image with Temp=%s", want, got)
		}
	}
}
