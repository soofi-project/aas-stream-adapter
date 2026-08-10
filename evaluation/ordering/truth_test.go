package ordering

import "testing"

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
