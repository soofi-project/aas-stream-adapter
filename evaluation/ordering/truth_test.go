package ordering

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestProbeValueFromDocument_ReadsADriverDecodedPostImage is the test that
// matters: it feeds the shapes the MongoDB driver actually produces.
//
// Decoding a change event's fullDocument into an `any` yields bson.D for
// embedded documents and bson.A for arrays — both defined types, so a type
// assertion to map[string]any or []any fails. A reader written against
// hand-built literals passes its unit test and then silently finds nothing in
// every real commit, which would surface as a ground truth of zero events.
func TestProbeValueFromDocument_ReadsADriverDecodedPostImage(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "urn:submodel:probe"},
		{Key: "submodelElements", Value: bson.A{
			bson.D{{Key: "idShort", Value: "Other"}, {Key: "value", Value: "7"}},
			bson.D{{Key: "idShort", Value: "OrderingProbe"}, {Key: "value", Value: "3000012"}},
		}},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	got, ok, err := probeValueFromDocument(doc, "OrderingProbe")

	if err != nil {
		t.Fatalf("probeValueFromDocument: %v", err)
	}
	if !ok {
		t.Fatal("probe element not found in a driver-decoded post-image")
	}
	if got != 3000012 {
		t.Errorf("value = %d, want 3000012", got)
	}
}

// mongoSubmodelDoc is the shape BaSyx Java persists through Spring Data: the
// Java class image, not AAS JSON — no modelType, a _class type hint on every
// level, and the AAS id in _id. See
// docs/knowledge/findings/mongodb/serialisierung-grundstruktur.md.
var mongoSubmodelDoc = map[string]any{
	"_id":     "urn:submodel:probe",
	"idShort": "ProbeSubmodel",
	"submodelElements": []any{
		map[string]any{"value": "7", "valueType": "INT", "idShort": "Other",
			"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultProperty"},
		map[string]any{"value": "3000012", "valueType": "INT", "idShort": "OrderingProbe",
			"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultProperty"},
	},
	"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultSubmodel",
}

func TestProbeValueFromDocument_ReadsThePostImageValue(t *testing.T) {
	got, ok, err := probeValueFromDocument(mongoSubmodelDoc, "OrderingProbe")

	if err != nil {
		t.Fatalf("probeValueFromDocument: %v", err)
	}
	if !ok {
		t.Fatal("probe element not found in the post-image")
	}
	if got != 3000012 {
		t.Errorf("value = %d, want 3000012", got)
	}
}

func TestProbeValueFromDocument_MissingProbeElementIsSkipped(t *testing.T) {
	doc := map[string]any{"_id": "urn:submodel:probe", "submodelElements": []any{}}

	_, ok, err := probeValueFromDocument(doc, "OrderingProbe")

	if err != nil {
		t.Fatalf("probeValueFromDocument: %v", err)
	}
	if ok {
		t.Error("a document without the probe element yielded a value")
	}
}

func TestProbeValueFromDocument_NonIntegerValueIsAnError(t *testing.T) {
	doc := map[string]any{"submodelElements": []any{
		map[string]any{"idShort": "OrderingProbe", "value": "55.0"},
	}}

	if _, _, err := probeValueFromDocument(doc, "OrderingProbe"); err == nil {
		t.Fatal("expected an error for a non-integer probe value")
	}
}
