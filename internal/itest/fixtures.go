//go:build integration

package itest

import (
	_ "embed"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// aasShellJSON is a representative BaSyx-Java / Spring Data MongoDB document:
// the AAS payload at the document root alongside MongoDB's "_id" and Spring's
// "_class" type hints (top-level and nested). Inserting it exercises the full
// decode path (cdc.DecodeDocument → jsonization), proving the reserved-key
// stripping handles a realistic shape rather than the hand-built, metadata-free
// fixtures the unit tests use.
//
//go:embed testdata/aas-shell.json
var aasShellJSON []byte

// AASShellDoc parses the embedded AAS shell fixture into a bson.D ready to
// insert into MongoDB, overriding both MongoDB's "_id" and the AAS "id" with
// the given id so callers can insert several distinct shells. The id is also
// the Kafka message key the publisher emits (payload.ObservableReference), so
// tests use it to locate the published event.
func AASShellDoc(t *testing.T, id string) bson.D {
	t.Helper()

	var doc bson.D
	if err := bson.UnmarshalExtJSON(aasShellJSON, true, &doc); err != nil {
		t.Fatalf("itest: parse aas-shell fixture: %v", err)
	}
	setField(&doc, "_id", id)
	setField(&doc, "id", id)
	return doc
}

// setField sets (or appends) the top-level key in doc to val.
func setField(doc *bson.D, key, val string) {
	for i := range *doc {
		if (*doc)[i].Key == key {
			(*doc)[i].Value = val
			return
		}
	}
	*doc = append(*doc, bson.E{Key: key, Value: val})
}

// springClass is the BaSyx-Java / Spring Data class-name prefix carried in
// every document's "_class" type hint (see
// docs/knowledge/findings/mongodb/serialisierung-grundstruktur.md).
const springClass = "org.eclipse.digitaltwin.aas4j.v3.model.impl."

// SubmodelDoc builds a BaSyx-Java-shaped submodel document without any
// BasicEventElement: the submodel payload at the root, "_id" as the submodel
// id, Spring "_class" hints on every level, and Java enum names (see
// docs/knowledge/findings/mongodb/enums-java-konstantennamen.md) — the shape
// cdc.DecodeDocument normalizes.
func SubmodelDoc(t *testing.T, submodelID string) bson.D {
	t.Helper()

	return bson.D{
		{Key: "_id", Value: submodelID},
		{Key: "idShort", Value: "TestSubmodel"},
		{Key: "submodelElements", Value: bson.A{
			bson.D{
				{Key: "_class", Value: springClass + "DefaultProperty"},
				{Key: "idShort", Value: "Temperature"},
				{Key: "valueType", Value: "INT"},
				{Key: "value", Value: "21"},
			},
		}},
		{Key: "_class", Value: springClass + "DefaultSubmodel"},
	}
}

// SubmodelWithBEEDoc builds a BaSyx-Java-shaped submodel document containing
// one BasicEventElement that observes the property observedIDShort within the
// same submodel and publishes to topic. The observed property itself is part
// of the document so the submodel decodes to a spec-valid model.
func SubmodelWithBEEDoc(t *testing.T, submodelID, observedIDShort, topic string) bson.D {
	t.Helper()

	return bson.D{
		{Key: "_id", Value: submodelID},
		{Key: "idShort", Value: "TestSubmodel"},
		{Key: "submodelElements", Value: bson.A{
			bson.D{
				{Key: "_class", Value: springClass + "DefaultProperty"},
				{Key: "idShort", Value: observedIDShort},
				{Key: "valueType", Value: "INT"},
				{Key: "value", Value: "21"},
			},
			bson.D{
				{Key: "_class", Value: springClass + "DefaultBasicEventElement"},
				{Key: "idShort", Value: "Event_" + observedIDShort},
				{Key: "direction", Value: "OUTPUT"},
				{Key: "state", Value: "ON"},
				{Key: "messageTopic", Value: topic},
				{Key: "observed", Value: bson.D{
					{Key: "_class", Value: springClass + "DefaultReference"},
					{Key: "type", Value: "MODEL_REFERENCE"},
					{Key: "keys", Value: bson.A{
						bson.D{
							{Key: "_class", Value: springClass + "DefaultKey"},
							{Key: "type", Value: "SUBMODEL"},
							{Key: "value", Value: submodelID},
						},
						bson.D{
							{Key: "_class", Value: springClass + "DefaultKey"},
							{Key: "type", Value: "PROPERTY"},
							{Key: "value", Value: observedIDShort},
						},
					}},
				}},
			},
		}},
		{Key: "_class", Value: springClass + "DefaultSubmodel"},
	}
}

// SubmodelWithNestedBEEDoc builds a BaSyx-Java-shaped submodel document whose
// only BasicEventElement is nested inside a SubmodelElementCollection's `value`
// array — the shape the pre-#101 scanner missed (its aggregation unwound only
// top-level submodelElements). The BEE observes the top-level property
// observedIDShort and publishes to topic; the wrapping SMC is named "Container".
//
// This mirrors the shape route.DiscoverFromSubmodel has always handled (via
// sm.Descend); the scanner integration test uses it to prove the startup scan
// now agrees (#101).
func SubmodelWithNestedBEEDoc(t *testing.T, submodelID, observedIDShort, topic string) bson.D {
	t.Helper()

	container := func(idShort string, value bson.A) bson.D {
		return bson.D{
			{Key: "_class", Value: springClass + "DefaultSubmodelElementCollection"},
			{Key: "idShort", Value: idShort},
			{Key: "value", Value: value},
		}
	}
	bee := bson.D{
		{Key: "_class", Value: springClass + "DefaultBasicEventElement"},
		{Key: "idShort", Value: "Event_" + observedIDShort},
		{Key: "direction", Value: "OUTPUT"},
		{Key: "state", Value: "ON"},
		{Key: "messageTopic", Value: topic},
		{Key: "observed", Value: bson.D{
			{Key: "_class", Value: springClass + "DefaultReference"},
			{Key: "type", Value: "MODEL_REFERENCE"},
			{Key: "keys", Value: bson.A{
				bson.D{
					{Key: "_class", Value: springClass + "DefaultKey"},
					{Key: "type", Value: "SUBMODEL"},
					{Key: "value", Value: submodelID},
				},
				bson.D{
					{Key: "_class", Value: springClass + "DefaultKey"},
					{Key: "type", Value: "PROPERTY"},
					{Key: "value", Value: observedIDShort},
				},
			}},
		}},
	}

	return bson.D{
		{Key: "_id", Value: submodelID},
		{Key: "idShort", Value: "TestSubmodel"},
		{Key: "submodelElements", Value: bson.A{
			bson.D{
				{Key: "_class", Value: springClass + "DefaultProperty"},
				{Key: "idShort", Value: observedIDShort},
				{Key: "valueType", Value: "INT"},
				{Key: "value", Value: "21"},
			},
			container("Container", bson.A{bee}),
		}},
		{Key: "_class", Value: springClass + "DefaultSubmodel"},
	}
}
