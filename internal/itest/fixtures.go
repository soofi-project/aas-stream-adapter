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
