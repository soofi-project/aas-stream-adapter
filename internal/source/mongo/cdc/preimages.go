package cdc

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MongoDB server error codes (https://www.mongodb.com/docs/manual/reference/error-codes/).
const (
	codeNamespaceNotFound = 26
	codeNamespaceExists   = 48
)

// EnablePreImages enables changeStreamPreAndPostImages on the given
// collection via collMod, so change streams opened with
// fullDocumentBeforeChange receive the document pre-image for
// update/replace/delete operations (#86).
//
// The command is idempotent — enabling an already-enabled collection is a
// no-op. It requires the collMod (and possibly createCollection) privilege
// and MongoDB >= 6.0; callers are expected to treat a failure as non-fatal
// (log a warning and run without differential events) rather than aborting
// startup.
//
// BaSyx creates its collections lazily on first write, so at adapter startup
// the collection usually does not exist yet and collMod fails with
// NamespaceNotFound (#103). In that case the collection is created directly
// with changeStreamPreAndPostImages enabled — BaSyx (Spring Data) uses a
// pre-existing collection as-is, so this removes the startup-order dependency.
// A concurrent creation losing the race (NamespaceExists) falls back to
// collMod on the now-existing collection. The pre-images kept in
// config.system.preimages are retained according to the server-wide
// changeStreamOptions.preAndPostImages.expireAfterSeconds setting.
func EnablePreImages(ctx context.Context, db *mongo.Database, collection string) error {
	preImages := bson.D{{Key: "enabled", Value: true}}
	collMod := bson.D{
		{Key: "collMod", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: preImages},
	}
	err := db.RunCommand(ctx, collMod).Err()
	if err == nil {
		return nil
	}
	if !isServerErrorCode(err, codeNamespaceNotFound) {
		return fmt.Errorf("enable pre-images on %s.%s: %w", db.Name(), collection, err)
	}

	create := bson.D{
		{Key: "create", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: preImages},
	}
	err = db.RunCommand(ctx, create).Err()
	if err == nil {
		return nil
	}
	if isServerErrorCode(err, codeNamespaceExists) {
		// Someone else created the collection between our collMod and create;
		// collMod now has a namespace to act on.
		if err := db.RunCommand(ctx, collMod).Err(); err != nil {
			return fmt.Errorf("enable pre-images on %s.%s: %w", db.Name(), collection, err)
		}
		return nil
	}
	return fmt.Errorf("create %s.%s with pre-images: %w", db.Name(), collection, err)
}

// DisablePreImages turns changeStreamPreAndPostImages off on the given
// collection, so the storage engine stops writing pre-images into
// config.system.preimages on every update (#134).
//
// It is the inverse of EnablePreImages and exists because
// changeStreamPreAndPostImages is a persistent *collection option*: not calling
// EnablePreImages is not the same as pre-images being off. On a collection a
// previous run left enabled, the write cost is still paid — whether or not any
// change stream is open — so a caller that wants pre-images off has to say so.
// The write-path evaluation depends on this to attribute that cost (#124).
//
// A missing collection is success: there is no option set to clear, and
// creating one just to disable a flag would be a surprising side effect of
// asking for less. Like EnablePreImages the command is idempotent and callers
// treat failure as non-fatal.
func DisablePreImages(ctx context.Context, db *mongo.Database, collection string) error {
	collMod := bson.D{
		{Key: "collMod", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: false}}},
	}
	err := db.RunCommand(ctx, collMod).Err()
	if err == nil || isServerErrorCode(err, codeNamespaceNotFound) {
		return nil
	}
	return fmt.Errorf("disable pre-images on %s.%s: %w", db.Name(), collection, err)
}

// isServerErrorCode reports whether err is a MongoDB server error with the
// given code.
func isServerErrorCode(err error, code int32) bool {
	var cmdErr mongo.CommandError
	return errors.As(err, &cmdErr) && cmdErr.Code == code
}
