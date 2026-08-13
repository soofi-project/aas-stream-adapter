package cdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The MongoDB mapping is coupled to BaSyx Java's *stored document shape*, not
// to AAS JSON: the AAS id lives in Mongo's `_id`, the concrete type lives in
// Spring Data's `_class` hint, and enum values carry BaSyx' Java names. None of
// that is specified anywhere — it is what the runtime happens to write — and
// all of it can change with a BaSyx release.
//
// It fails silently when it does. A `_class` hint that moved leaves nested
// elements without a modelType and the SDK rejects the document; an `_id` that
// stopped being a string breaks the change-event decode for *every* operation
// type at once (see ChangeEvent.DocumentKey). Both surface as an adapter that
// connects, streams, and emits nothing.
//
// This guard is weaker than the PostgreSQL one and deliberately so, because
// there is nothing stronger available: **the database carries no version marker
// at all**. BaSyx Java writes no schema version anywhere in MongoDB; the only
// version that exists is the container image tag, which is outside what a log
// reader can see. So the check cannot be "is this a version I know" — it can
// only be "does a real document still have the shape the mapping needs". That
// is a bounded mitigation, not a version check, and it catches a shape change
// at startup rather than an unrelated one that happens to leave the shape
// intact.

// ErrDocumentShape is returned when a stored document does not have the shape
// the mapping depends on.
var ErrDocumentShape = errors.New("cdc: stored document does not match the mapping's assumptions")

// VerifyDocumentShape samples one document from coll and runs it through decode
// — the adapter's own mapping — to confirm the stored shape is still one the
// mapping can read.
//
// Running the real mapping rather than asserting a list of field names is the
// whole point: a hand-written list is a second description of the same coupling
// and would drift away from the first. Whatever the mapping actually needs, it
// needs here too.
//
// An **empty collection is not a failure**. A repository that has not been
// written to yet carries no evidence either way, and refusing to start on a
// fresh deployment would make the guard a bootstrap break. It logs and
// continues; the shape is then first exercised by the first real event, where a
// mismatch is at least a decode error rather than silence.
func VerifyDocumentShape(ctx context.Context, coll *mongo.Collection, log *slog.Logger, decode func(bson.Raw) error) error {
	if log == nil {
		log = slog.Default()
	}

	var doc bson.Raw
	// Natural order, no sort: this is a shape probe over documents the runtime
	// writes uniformly, and a sort on an unindexed field over a repository at
	// evaluation scale is an expensive way to learn the same thing.
	err := coll.FindOne(ctx, bson.D{}, options.FindOne()).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		log.Info("cdc: collection is empty — the mapping's assumptions about the stored "+
			"document shape could not be checked at startup",
			"collection", coll.Name())
		return nil
	}
	if err != nil {
		return fmt.Errorf("cdc: sample a document from %s: %w", coll.Name(), err)
	}

	// The identifier check is separate because the mapping cannot make it. The
	// AAS id is restored from a *string* `_id` (synthesizeIDFromMongoID), and a
	// non-string one is silently skipped there — leaving a document without the
	// Identifiable.id the SDK requires, which reads as a decode failure rather
	// than as the type change it is.
	if err := checkStringID(doc); err != nil {
		return err
	}

	if err := decode(doc); err != nil {
		return fmt.Errorf("%w: a document in %s did not decode through the mapping: %w. "+
			"The mapping reads BaSyx Java's stored shape (AAS id in _id, concrete type in "+
			"Spring's _class hint, BaSyx enum names), none of which is specified — a BaSyx "+
			"upgrade can change it, and the failure is otherwise an adapter that streams and "+
			"emits nothing",
			ErrDocumentShape, coll.Name(), err)
	}
	return nil
}

// checkStringID asserts the document's _id is a string, which is what carries
// the AAS identifier in BaSyx Java's mapping.
func checkStringID(doc bson.Raw) error {
	value, err := doc.LookupErr("_id")
	if err != nil {
		return fmt.Errorf("%w: a sampled document has no _id", ErrDocumentShape)
	}
	if value.Type != bson.TypeString {
		return fmt.Errorf("%w: _id is BSON type %s, not a string — BaSyx Java stores the AAS "+
			"identifier there and persists no separate \"id\" field, so a non-string _id leaves "+
			"every event without an identifier and breaks the change-event decode for every "+
			"operation type at once",
			ErrDocumentShape, value.Type)
	}
	return nil
}
