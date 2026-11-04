package cdc

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MongoDB server error codes (https://www.mongodb.com/docs/manual/reference/error-codes/).
const (
	codeNamespaceNotFound = 26
	codeNamespaceExists   = 48
)

// EnablePreImages enables changeStreamPreAndPostImages on the given
// collection via collMod, so change streams opened with
// fullDocumentBeforeChange receive the document pre-image for
// update/replace/delete operations.
//
// The command is idempotent — enabling an already-enabled collection is a
// no-op. It requires the collMod (and possibly createCollection) privilege
// and MongoDB >= 6.0. Sources call RequirePreImages, which turns a failure
// into a startup error: loss-free delivery depends on the recorded image.
//
// BaSyx creates its collections lazily on first write, so at adapter startup
// the collection usually does not exist yet and collMod fails with
// NamespaceNotFound. In that case the collection is created directly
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

// enablePreImagesFunc is EnablePreImages' signature, so RequirePreImages can be
// tested against a privilege failure without a MongoDB that enforces auth.
type enablePreImagesFunc func(ctx context.Context, db *mongo.Database, collection string) error

// RequirePreImages enables changeStreamPreAndPostImages on the collection and
// fails when that is not possible.
//
// Loss-free delivery depends on the recorded post-image: without it a source
// would have to read the document back when the event is fetched, which
// returns the state of now, not of the commit. A source that cannot get
// pre-images therefore must not start, and the error names what the
// deployment has to provide: MongoDB 6.0 or newer and the collMod and
// createCollection privileges on the watched collection. The wrapped error is
// the server's own, unclassified, since its code differs between a missing
// privilege and an unsupported version.
func RequirePreImages(ctx context.Context, db *mongo.Database, collection string) error {
	return requirePreImages(ctx, db, collection, EnablePreImages)
}

func requirePreImages(ctx context.Context, db *mongo.Database, collection string, enable enablePreImagesFunc) error {
	if err := enable(ctx, db, collection); err != nil {
		return fmt.Errorf("change-stream pre-images are required for loss-free delivery but could not be enabled on %s.%s "+
			"(needs MongoDB 6.0 or newer and the collMod and createCollection privileges on that collection): %w",
			db.Name(), collection, err)
	}
	return nil
}

// DisablePreImages turns changeStreamPreAndPostImages off on the given
// collection, so the storage engine stops writing pre-images into
// config.system.preimages on every update.
//
// It is the inverse of EnablePreImages and exists because
// changeStreamPreAndPostImages is a persistent *collection option*: not calling
// EnablePreImages is not the same as pre-images being off. On a collection a
// previous run left enabled, the write cost is still paid — whether or not any
// change stream is open — so a caller that wants pre-images off has to say so.
// The write-path evaluation depends on this to attribute that cost.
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

// ChangeStreamImageModes returns the fullDocument and fullDocumentBeforeChange
// modes a source opens its change stream with.
//
// With pre-images both are Required: the post-image is the one recorded for
// the commit, and an image that is missing (expired by TTL, or never recorded)
// is an error that ends the stream rather than an empty fullDocument the
// mapping would drop. Without pre-images (the measurement-only lossy mode and
// the bridge's whole-entity maintainer, which only rebuilds an index) there is
// no recorded image, so the fetch-time UpdateLookup is the only option.
func ChangeStreamImageModes(preImages bool) (fullDocument, beforeChange options.FullDocument) {
	if preImages {
		return options.Required, options.Required
	}
	return options.UpdateLookup, options.WhenAvailable
}
