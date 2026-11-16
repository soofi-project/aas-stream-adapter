// Package aas implements mirror.SourceAdapter for the BaSyx Java AAS
// shells collection in MongoDB.
//
// The adapter opens a change stream on the configured collection, decodes
// each change event to an event.AasEvent, and emits it on a channel together
// with the MongoDB resume token as the StreamItem.Checkpoint.
//
// Lifecycle mapping:
//
//   - insert  → AasCreated
//   - delete  → AasDeleted
//   - update  → AasUpdated
//   - replace → AasUpdated
//   - other (drop, invalidate, dropDatabase, rename) → ignored
//
// Differential events (SM_REF_ADDED / SM_REF_DELETED / ASSET_INFORMATION_SET)
// are expanded from update/replace changes via change-stream pre-image
// diffing: New enables changeStreamPreAndPostImages on the collection
// (required: the source does not start without it) and Start opens the stream
// with fullDocumentBeforeChange, so pre and post document arrive in one event
// and are diffed. Only the measurement-only lossy mode falls back to
// whole-entity AasUpdated events.
package aas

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

// DefaultCollectionName is the shells collection.
//
// This matches BaSyx Java V2's default for the
// "basyx.aasrepository.mongodb.collectionName" property. If a deployment
// overrides that property, pass the matching name via Config.CollectionName.
const DefaultCollectionName = "aas-repo"

// SourceName is returned by Adapter.Name() for logging and metrics.
const SourceName = "mongodb-aas-repo"

// Config configures the MongoDB AAS source adapter.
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
	// LossyNoPreImages is a measurement-only switch. It turns
	// changeStreamPreAndPostImages off on the collection, so the adapter
	// emits whole-entity AasUpdated events built from a document read back
	// when the event is fetched. That read returns the state of now, not of
	// the commit, so the source loses values under concurrent writes. It
	// exists so the write-path evaluation can attribute the cost of
	// pre-image capture; a deployment must never set it. It actively clears
	// the option rather than just skipping the enable — see
	// cdc.DisablePreImages.
	LossyNoPreImages bool
}

// Adapter implements mirror.SourceAdapter for the BaSyx Java AAS shells
// collection in MongoDB.
//
// Use New to construct an Adapter; Close releases the underlying client.
type Adapter struct {
	// Notifier implements mirror.ReadyNotifier; Start signals it once the source
	// is observing changes.
	ready.Notifier

	client *mongo.Client
	coll   *mongo.Collection
	log    *slog.Logger
	// preImages records whether this source enabled
	// changeStreamPreAndPostImages on the collection: only then do update
	// events carry a post-image recorded for the commit. False only in the
	// measurement-only LossyNoPreImages mode.
	preImages bool
}

// Compile-time assertion that Adapter satisfies mirror.SourceAdapter.
var _ mirror.SourceAdapter = (*Adapter)(nil)

// New connects to MongoDB, pings it, and returns an Adapter over the
// configured AAS collection.
func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if cfg.URI == "" {
		return nil, errors.New("mongo/aas: Config.URI is required")
	}
	dbName, err := cdc.ResolveDatabaseName(cfg.URI, cfg.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("mongo/aas: %w", err)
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
		return nil, fmt.Errorf("mongo/aas: connect: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/aas: ping: %w", err)
	}

	db := client.Database(cfg.DatabaseName)
	// Pre-images are a requirement, not an optimisation: they are what lets
	// an event's value come from the log instead of a read-back. A source
	// that cannot enable them does not start. The one exception is the
	// measurement-only LossyNoPreImages switch, which clears the option on
	// purpose and says so loudly.
	preImages := false
	if cfg.LossyNoPreImages {
		logger.Warn("mongo/aas: MEASUREMENT-ONLY mode: pre-images are disabled and events are read back at fetch time; values are lost under concurrent writes")
		// Actively clear the option rather than just skipping the enable — it
		// persists on the collection, so a previous run could otherwise leave
		// the pre-image write cost being paid behind our back.
		if err := cdc.DisablePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/aas: %w", err)
		}
	} else {
		if err := cdc.RequirePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/aas: %w", err)
		}
		preImages = true
	}

	coll := db.Collection(cfg.CollectionName)
	// A bounded mitigation, not a version check: MongoDB carries no BaSyx
	// schema marker at all, so the most that can be asserted is that a real
	// stored document still decodes through the mapping. See
	// cdc.VerifyDocumentShape.
	if err := cdc.VerifyDocumentShape(ctx, coll, logger, func(doc bson.Raw) error {
		_, err := decodeAAS(doc)
		return err
	}); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/aas: %w", err)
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
// It opens a change stream on the AAS collection and emits one StreamItem
// per observed change. The MongoDB resume token is carried as
// StreamItem.Checkpoint (raw bson.Raw bytes).
//
// When from is non-empty, the change stream resumes after that token
// (ResumeAfter). When from is empty, the stream starts at the current
// position (live tail; no backfill of pre-existing data).
//
// The returned channel is closed when ctx is cancelled or the underlying
// change stream terminates irrecoverably.
func (a *Adapter) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	// With pre-images the post-image is the one recorded for the commit:
	// exact per-commit fidelity no matter when the adapter fetches the event.
	// Required, not WhenAvailable, makes a missing image an error that ends
	// the stream: MongoDB expires images by TTL independent of any reader, and
	// an expired one must stop the adapter, not silently drop the event.
	// Without pre-images (measurement-only mode) there is no recorded image, so
	// the fetch-time UpdateLookup is the only option.
	fullDocument, beforeChange := cdc.ChangeStreamImageModes(a.preImages)
	opts := options.ChangeStream().
		SetFullDocument(fullDocument).
		SetFullDocumentBeforeChange(beforeChange)
	if len(from) > 0 {
		var tok any
		if err := bson.Unmarshal(from, &tok); err != nil {
			return nil, fmt.Errorf("mongo/aas: invalid resume token: %w", err)
		}
		opts = opts.SetResumeAfter(tok)
	}

	stream, err := a.coll.Watch(ctx, mongo.Pipeline{}, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo/aas: open change stream: %w", err)
	}

	// The change stream is open on the server: from here on every change is
	// observed, so a producer may start writing.
	a.Signal()

	// stream.ResumeToken() right after opening is the change stream's own
	// initial position — the resume token it was opened with (SetResumeAfter),
	// or a fresh, valid live-tail token when from was empty. Seeding prevToken
	// from this instead of the raw (possibly empty) from means the first
	// non-final item of a multi-event expansion, on a completely fresh start,
	// still carries a real, non-empty resume token instead of one
	// indistinguishable from "nothing ever stored".
	ch := make(chan mirror.StreamItem)
	go a.pump(ctx, stream, ch, mirror.Checkpoint(stream.ResumeToken()))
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
func (a *Adapter) pump(ctx context.Context, stream *mongo.ChangeStream, ch chan<- mirror.StreamItem, from mirror.Checkpoint) {
	defer close(ch)
	defer stream.Close(context.Background())

	// prevToken is the checkpoint carried by non-final items of a multi-event
	// expansion (see below); it starts at the token the stream resumed from
	// (from is the stream's own initial resume token, never empty — see Start).
	prevToken := from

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
				a.log.Error("mongo/aas: change stream terminated", "error", err)
				return
			}
			return
		}

		var raw bson.Raw
		if err := stream.Decode(&raw); err != nil {
			// Skip unparseable events rather than killing the stream, but log
			// so the loss isn't silent: this event is gone for good once a
			// later event's checkpoint is stored.
			a.log.Error("mongo/aas: failed to decode change-stream event, dropping it", "error", err)
			continue
		}

		events, err := mapChangeEvents(raw, a.log)
		if err != nil {
			a.log.Error("mongo/aas: failed to map change-stream event, dropping it", "error", err)
			continue
		}

		// The commit identifier travels on the published wire payload, so it
		// is derived for every change (a clusterTime bson lookup).
		commitID := cdc.CommitIDFromRaw(raw)
		resumeToken := stream.ResumeToken()

		// A change that maps to zero events gets a checkpoint-only item so the
		// durable checkpoint advances even when there is nothing to publish
		// (drop/invalidate, rename).
		if len(events) == 0 {
			item := mirror.StreamItem{
				Checkpoint:     mirror.Checkpoint(resumeToken),
				CheckpointOnly: true,
				CommitID:       commitID,
			}
			select {
			case ch <- item:
			case <-ctx.Done():
				return
			}
			prevToken = mirror.Checkpoint(resumeToken)
			continue
		}

		// The pipeline stores the checkpoint after every published item, so
		// only the LAST event of a multi-event expansion may carry this
		// change's resume token — if every item carried it, a crash between
		// two items would resume past the change and drop the remaining
		// events. Non-final items carry the previous token instead, so a
		// crash mid-expansion re-emits the whole change on resume
		// (at-least-once; same pattern as the postgres adapter).
		for i, ev := range events {
			cp := mirror.Checkpoint(resumeToken)
			if i < len(events)-1 {
				cp = prevToken
			}
			item := mirror.StreamItem{
				Event:      ev,
				Checkpoint: cp,
				CommitID:   commitID,
			}
			select {
			case ch <- item:
			case <-ctx.Done():
				return
			}
		}
		prevToken = mirror.Checkpoint(resumeToken)
	}
}
