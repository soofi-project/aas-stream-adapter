package cdc

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// EnablePreImages enables changeStreamPreAndPostImages on the given
// collection via collMod, so change streams opened with
// fullDocumentBeforeChange receive the document pre-image for
// update/replace/delete operations (#86).
//
// The command is idempotent — enabling an already-enabled collection is a
// no-op. It requires the collMod privilege and MongoDB >= 6.0; callers are
// expected to treat a failure as non-fatal (log a warning and run without
// differential events) rather than aborting startup.
//
// collMod on a collection that does not exist yet fails with NamespaceNotFound;
// BaSyx creates its collections lazily on first write, so callers should
// surface the error as a warning only. The pre-images kept in
// config.system.preimages are retained according to the server-wide
// changeStreamOptions.preAndPostImages.expireAfterSeconds setting.
func EnablePreImages(ctx context.Context, db *mongo.Database, collection string) error {
	cmd := bson.D{
		{Key: "collMod", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}},
	}
	if err := db.RunCommand(ctx, cmd).Err(); err != nil {
		return fmt.Errorf("enable pre-images on %s.%s: %w", db.Name(), collection, err)
	}
	return nil
}
