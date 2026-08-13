package cdc

import (
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// raw marshals a document the way the driver hands one to the guard.
func raw(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return bson.Raw(b)
}

// TestCheckStringIDAcceptsBasyxsShape: BaSyx Java puts the AAS identifier, an
// IRI, straight into _id.
func TestCheckStringIDAcceptsBasyxsShape(t *testing.T) {
	doc := raw(t, bson.D{{Key: "_id", Value: "urn:submodel:mir100:001:operationaldata"}})
	if err := checkStringID(doc); err != nil {
		t.Errorf("checkStringID rejected BaSyx' own shape: %v", err)
	}
}

// TestCheckStringIDRejectsANonStringID pins the failure the mapping cannot
// report itself: synthesizeIDFromMongoID silently skips a non-string _id,
// leaving every event without the identifier the SDK requires — and the change
// event decode fails for every operation type at once, not just for deletes.
func TestCheckStringIDRejectsANonStringID(t *testing.T) {
	doc := raw(t, bson.D{{Key: "_id", Value: bson.NewObjectID()}})
	err := checkStringID(doc)
	if err == nil {
		t.Fatal("checkStringID accepted an ObjectID _id; want an error")
	}
	if !errors.Is(err, ErrDocumentShape) {
		t.Errorf("error does not wrap ErrDocumentShape: %v", err)
	}
}

// TestCheckStringIDRejectsAMissingID: no _id at all is not a shape the mapping
// can work with either, and a Mongo document without one cannot occur by
// accident.
func TestCheckStringIDRejectsAMissingID(t *testing.T) {
	doc := raw(t, bson.D{{Key: "idShort", Value: "Operational"}})
	if err := checkStringID(doc); !errors.Is(err, ErrDocumentShape) {
		t.Errorf("checkStringID(no _id) = %v, want an ErrDocumentShape", err)
	}
}
