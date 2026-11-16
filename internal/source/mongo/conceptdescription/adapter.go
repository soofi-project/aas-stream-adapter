// Package conceptdescription implements mirror.SourceAdapter for the BaSyx
// concept description repository MongoDB backend.
//
// The concept description repository is a collection of ConceptDescription
// documents. From a change-stream perspective it is identical to the AAS and
// submodel repositories, so the adapter mirrors those, emitting
// event.ConceptDescriptionEvent.
//
// The adapter opens a change stream on the configured collection, decodes
// each change event to an event.ConceptDescriptionEvent, and emits it on a
// channel together with the MongoDB resume token as the StreamItem.Checkpoint.
//
// Lifecycle mapping:
//
//   - insert  → CdCreated
//   - delete  → CdDeleted
//   - update  → CdUpdated
//   - replace → CdUpdated
//   - other (drop, invalidate, dropDatabase, rename) → ignored
//
// ConceptDescriptions have no sub-element lifecycle, so unlike the AAS and
// submodel adapters there are no deferred differential events: the mapping
// above is complete.
package conceptdescription

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// DefaultCollectionName is the concept description repository collection.
//
// This matches BaSyx Java V2's default for the
// "basyx.cdrepository.mongodb.collectionName" property. If a deployment
// overrides that property, pass the matching name via Config.CollectionName.
const DefaultCollectionName = "cd-repo"

// SourceName is returned by Adapter.Name() for logging and metrics.
const SourceName = "mongodb-concept-description-repo"

// Config configures the MongoDB concept description source adapter.
type Config struct {
	// URI is the MongoDB connection string (e.g.
	// "mongodb://user:pass@host:27017/db?authSource=admin"). Required.
	URI string
	// DatabaseName overrides the database to watch. When empty, the default
	// database from the connection URI is used (see cdc.ResolveDatabaseName).
	DatabaseName string
	// CollectionName defaults to DefaultCollectionName when empty.
	CollectionName string
	// Logger receives warnings for change-stream events that could not be
	// decoded or mapped. Defaults to slog.Default() when nil.
	Logger *slog.Logger
	// LossyNoPreImages is a measurement-only switch: it turns
	// changeStreamPreAndPostImages off on the collection, so updates are
	// read back when the event is fetched, which returns the state of now,
	// not of the commit. A deployment must never set it. See
	// cdc.DisablePreImages.
	LossyNoPreImages bool
}

// Adapter implements mirror.SourceAdapter for the BaSyx concept description
// repository collection in MongoDB.
//
// Use New to construct an Adapter; Close releases the underlying client.
type Adapter struct {
	// Notifier implements mirror.ReadyNotifier; Start signals it once the source
	// is observing changes.
	ready.Notifier

	client *mongo.Client
	coll   *mongo.Collection
	log    *slog.Logger
	// preImages records whether pre-images are enabled, i.e. whether update
	// events carry a post-image recorded for the commit. False only in the
	// measurement-only LossyNoPreImages mode.
	preImages bool
}

// Compile-time assertion that Adapter satisfies mirror.SourceAdapter.
var _ mirror.SourceAdapter = (*Adapter)(nil)

// New connects to MongoDB, pings it, and returns an Adapter over the
// configured concept description collection.
func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if cfg.URI == "" {
		return nil, errors.New("mongo/conceptdescription: Config.URI is required")
	}
	dbName, err := cdc.ResolveDatabaseName(cfg.URI, cfg.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("mongo/conceptdescription: %w", err)
	}
	cfg.DatabaseName = dbName
	if cfg.CollectionName == "" {
		cfg.CollectionName = DefaultCollectionName
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	client, err := mongo.Connect(options.Client().ApplyURI(cfg.URI))
	if err != nil {
		return nil, fmt.Errorf("mongo/conceptdescription: connect: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/conceptdescription: ping: %w", err)
	}

	db := client.Database(cfg.DatabaseName)
	// Pre-images are a requirement: they are what lets an update's value come
	// from the log instead of a read-back, and they let a CdDeleted event
	// carry the removed entity. The source does not start without them, except
	// in the measurement-only LossyNoPreImages mode.
	preImages := false
	if cfg.LossyNoPreImages {
		logger.Warn("mongo/conceptdescription: MEASUREMENT-ONLY mode: pre-images are disabled and events are read back at fetch time; values are lost under concurrent writes")
		if err := cdc.DisablePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/conceptdescription: %w", err)
		}
	} else {
		if err := cdc.RequirePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/conceptdescription: %w", err)
		}
		preImages = true
	}

	coll := db.Collection(cfg.CollectionName)
	// A bounded mitigation, not a version check: MongoDB carries no BaSyx
	// schema marker at all, so the most that can be asserted is that a real
	// stored document still decodes through the mapping. See
	// cdc.VerifyDocumentShape.
	if err := cdc.VerifyDocumentShape(ctx, coll, logger, func(doc bson.Raw) error {
		_, err := decodeConceptDescription(doc)
		return err
	}); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/conceptdescription: %w", err)
	}

	return &Adapter{
		client:    client,
		coll:      coll,
		log:       logger,
		preImages: preImages,
	}, nil
}

// Name implements mirror.SourceAdapter.
func (a *Adapter) Name() string { return SourceName }

// Start implements mirror.SourceAdapter.
//
// It opens a change stream on the concept description collection and emits one
// StreamItem per observed change. The MongoDB resume token is carried as
// StreamItem.Checkpoint (raw bson.Raw bytes).
//
// When from is non-empty, the change stream resumes after that token
// (ResumeAfter). When from is empty, the stream starts at the current
// position (live tail; no backfill of pre-existing data).
//
// The returned channel is closed when ctx is cancelled or the underlying
// change stream terminates irrecoverably.
func (a *Adapter) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	// With pre-images the post-image is the one recorded for the commit, and
	// Required makes a missing (expired) image an error that ends the stream
	// instead of a silently dropped or stale event. Without them
	// (measurement-only mode) the fetch-time UpdateLookup is the only option.
	fullDocument, beforeChange := cdc.ChangeStreamImageModes(a.preImages)
	opts := options.ChangeStream().
		SetFullDocument(fullDocument).
		SetFullDocumentBeforeChange(beforeChange)
	if len(from) > 0 {
		var tok any
		if err := bson.Unmarshal(from, &tok); err != nil {
			return nil, fmt.Errorf("mongo/conceptdescription: invalid resume token: %w", err)
		}
		opts = opts.SetResumeAfter(tok)
	}

	stream, err := a.coll.Watch(ctx, mongo.Pipeline{}, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo/conceptdescription: open change stream: %w", err)
	}

	// The change stream is open on the server: from here on every change is
	// observed, so a producer may start writing.
	a.Signal()

	ch := make(chan mirror.StreamItem)
	go a.pump(ctx, stream, ch)
	return ch, nil
}

// Close releases the underlying MongoDB client. It is safe to call multiple
// times.
func (a *Adapter) Close() error {
	if a.client == nil {
		return nil
	}
	err := a.client.Disconnect(context.Background())
	a.client = nil
	return err
}

// pump drains the change stream and forwards decoded events to ch. It
// closes both ch and stream on exit.
//
// TODO: classify resumable vs fatal errors and resume the change
// stream with the last resume token on transient failures instead of
// terminating. For now any error from stream.Err() is treated as terminal.
func (a *Adapter) pump(ctx context.Context, stream *mongo.ChangeStream, ch chan<- mirror.StreamItem) {
	defer close(ch)
	defer stream.Close(context.Background())

	for {
		// Honor ctx cancellation between Next calls; Next also takes
		// ctx but a non-blocking select here avoids a race when ctx is
		// cancelled during a long-running Next.
		select {
		case <-ctx.Done():
			return
		default:
		}

		if !stream.Next(ctx) {
			if err := stream.Err(); err != nil {
				a.log.Error("mongo/conceptdescription: change stream terminated", "error", err)
				return
			}
			return
		}

		var raw bson.Raw
		if err := stream.Decode(&raw); err != nil {
			// Skip unparseable events rather than killing the stream, but log
			// so the loss isn't silent: this event is gone for good once a
			// later event's checkpoint is stored.
			a.log.Error("mongo/conceptdescription: failed to decode change-stream event, dropping it", "error", err)
			continue
		}

		ev, err := mapChangeEvent(raw)
		if err != nil {
			a.log.Error("mongo/conceptdescription: failed to map change-stream event, dropping it", "error", err)
			continue
		}

		// The commit identifier travels on the published wire payload, so it
		// is derived for every change (a clusterTime bson lookup).
		commitID := cdc.CommitIDFromRaw(raw)
		resumeToken := stream.ResumeToken()

		// A change that maps to no event (drop/dropDatabase/invalidate/rename)
		// still gets a checkpoint-only item so the durable checkpoint
		// advances even when there is nothing to publish — matching the aas
		// and submodel adapters.
		var item mirror.StreamItem
		if ev == nil {
			item = mirror.StreamItem{
				Checkpoint:     mirror.Checkpoint(resumeToken),
				CheckpointOnly: true,
				CommitID:       commitID,
			}
		} else {
			item = mirror.StreamItem{
				Event:      ev,
				Checkpoint: mirror.Checkpoint(resumeToken),
				CommitID:   commitID,
			}
		}
		select {
		case ch <- item:
		case <-ctx.Done():
			return
		}
	}
}
