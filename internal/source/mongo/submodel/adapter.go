// Package submodel implements mirror.SourceAdapter for BaSyx submodels in
// MongoDB.
//
// The adapter defaults to the "submodel-repo" collection used by the BaSyx
// AAS Environment (Spring Data repository name). The standalone BaSyx
// submodel-service uses "submodel-service" — override via
// SOURCE_SM_COLLECTION (or SOURCE_COLLECTION) when deploying against that
// service. From a change-stream perspective the
// two collections are identical, so the adapter is collection-agnostic and
// mirrors the AAS repository adapter, emitting event.SubmodelEvent instead
// of event.AasEvent.
//
// The adapter opens a change stream on the configured collection, decodes
// each change event to an event.SubmodelEvent, and emits it on a channel
// together with the MongoDB resume token as the StreamItem.Checkpoint.
//
// Lifecycle mapping:
//
//   - insert  → SmCreated
//   - delete  → SmDeleted
//   - update  → SmUpdated
//   - replace → SmUpdated
//   - other (drop, invalidate, dropDatabase, rename) → ignored
//
// SubmodelElement-level differential events (SME_CREATED / SME_UPDATED /
// SME_DELETED) are expanded from update/replace changes via change-stream
// pre-image diffing: New enables changeStreamPreAndPostImages on the
// collection (required: the source does not start without it) and Start opens
// the stream with fullDocumentBeforeChange, so pre and post document arrive in
// one event and are diffed per top-level element. Only the measurement-only
// lossy mode falls back to whole-entity SmUpdated events.
package submodel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// DefaultCollectionName is the submodel repository collection used by the
// BaSyx AAS Environment. The standalone submodel-service uses
// "submodel-service" instead — override via SOURCE_SM_COLLECTION (or
// SOURCE_COLLECTION) when deploying against that service.
const DefaultCollectionName = "submodel-repo"

// SourceName is returned by Adapter.Name() for logging and metrics.
const SourceName = "mongodb-submodel-repo"

// Config configures the MongoDB submodel source adapter.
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
	// WholeEntityEvents disables the pre-image based differential expansion:
	// the adapter emits only whole-entity SmCreated / SmUpdated /
	// SmDeleted and does not enable pre-images on the collection. Consumers
	// that need the full document on every change — e.g. the bridge's index
	// maintainer, which re-extracts BasicEventElement registrations from the
	// whole submodel — set this; the event pipelines leave it false.
	//
	// It leaves the collection's pre-image option untouched rather than
	// disabling it: the bridge runs a whole-entity maintainer source and a
	// differential pipeline source against the same collection, and the
	// pipeline depends on the pre-images the maintainer does not want.
	WholeEntityEvents bool
	// LossyNoPreImages is a measurement-only switch. It turns
	// changeStreamPreAndPostImages off on the collection, degrading to
	// whole-entity SmUpdated events built from a document read back when the
	// event is fetched, which returns the state of now, not of the commit, so
	// values are lost under concurrent writes. Distinct from
	// WholeEntityEvents on purpose: that one is the bridge's index-maintainer
	// requirement and only declines pre-images for itself, whereas this is
	// the write-path evaluation's knob and must actually stop the database
	// paying the pre-image write cost — see cdc.DisablePreImages for why
	// "don't enable" is not the same as "off". A deployment must never set
	// it. Do not merge the two: a bridge maintainer that disabled pre-images
	// would break its own sibling.
	LossyNoPreImages bool
	// Metrics receives per-change timing spans (receive, reconstruct, handoff)
	// when set; nil (the default) records nothing and keeps the hot path
	// unchanged. The composition root derives it from EVENT_METRICS.
	Metrics measure.Recorder
}

// Adapter implements mirror.SourceAdapter for the BaSyx submodel service
// collection in MongoDB.
//
// Use New to construct an Adapter; Close releases the underlying client.
type Adapter struct {
	// Notifier implements mirror.ReadyNotifier; Start signals it once the source
	// is observing changes.
	ready.Notifier

	client      *mongo.Client
	coll        *mongo.Collection
	log         *slog.Logger
	wholeEntity bool
	// metrics records per-change timing spans when the configuration enabled
	// them; nil keeps the pump free of timestamp bookkeeping.
	metrics measure.Recorder
	// preImages records whether this source enabled
	// changeStreamPreAndPostImages on the collection: only then do update
	// events carry a post-image recorded for the commit, which is what
	// fullDocument=required returns.
	preImages bool
}

// Compile-time assertion that Adapter satisfies mirror.SourceAdapter.
var _ mirror.SourceAdapter = (*Adapter)(nil)

// New connects to MongoDB, pings it, and returns an Adapter over the
// configured submodel collection.
func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if cfg.URI == "" {
		return nil, errors.New("mongo/submodel: Config.URI is required")
	}
	dbName, err := cdc.ResolveDatabaseName(cfg.URI, cfg.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("mongo/submodel: %w", err)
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
		return nil, fmt.Errorf("mongo/submodel: connect: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/submodel: ping: %w", err)
	}

	db := client.Database(cfg.DatabaseName)
	// Three-way, and the middle case is the subtle one. Pre-images are a
	// requirement for the differential pipeline source: they are what lets an
	// event's value come from the log instead of a read-back, so that source
	// does not start without them.
	preImages := false
	switch {
	case cfg.LossyNoPreImages:
		logger.Warn("mongo/submodel: MEASUREMENT-ONLY mode: pre-images are disabled and events are read back at fetch time; values are lost under concurrent writes")
		// Actively clear the persistent option, so a previous run cannot leave
		// the pre-image write cost being paid behind our back.
		if err := cdc.DisablePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/submodel: %w", err)
		}
	case cfg.WholeEntityEvents:
		// Neither enable nor disable: this source does not want pre-images, but
		// the bridge runs a whole-entity maintainer source alongside a
		// differential pipeline source on the *same* collection, and disabling
		// here would switch them off underneath that sibling.
	default:
		if err := cdc.RequirePreImages(ctx, db, cfg.CollectionName); err != nil {
			_ = client.Disconnect(ctx)
			return nil, fmt.Errorf("mongo/submodel: %w", err)
		}
		preImages = true
	}

	coll := db.Collection(cfg.CollectionName)
	// A bounded mitigation, not a version check: MongoDB carries no BaSyx
	// schema marker at all, so the most that can be asserted is that a real
	// stored document still decodes through the mapping. See
	// cdc.VerifyDocumentShape.
	if err := cdc.VerifyDocumentShape(ctx, coll, logger, func(doc bson.Raw) error {
		_, err := decodeSubmodel(doc)
		return err
	}); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/submodel: %w", err)
	}

	return &Adapter{
		client:      client,
		coll:        coll,
		log:         logger,
		wholeEntity: cfg.WholeEntityEvents,
		metrics:     cfg.Metrics,
		preImages:   preImages,
	}, nil
}

// Name implements mirror.SourceAdapter.
func (a *Adapter) Name() string { return SourceName }

// Start implements mirror.SourceAdapter.
//
// It opens a change stream on the submodel collection and emits one StreamItem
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
	// Without pre-images (the bridge's whole-entity maintainer, which only
	// rebuilds an index, and the measurement-only mode) there is no recorded
	// image, so the fetch-time UpdateLookup is the only option.
	fullDocument, beforeChange := cdc.ChangeStreamImageModes(a.preImages)
	opts := options.ChangeStream().
		SetFullDocument(fullDocument).
		SetFullDocumentBeforeChange(beforeChange)
	if len(from) > 0 {
		var tok any
		if err := bson.Unmarshal(from, &tok); err != nil {
			return nil, fmt.Errorf("mongo/submodel: invalid resume token: %w", err)
		}
		opts = opts.SetResumeAfter(tok)
	}

	stream, err := a.coll.Watch(ctx, mongo.Pipeline{}, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo/submodel: open change stream: %w", err)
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
				a.log.Error("mongo/submodel: change stream terminated", "error", err)
				return
			}
			// No error from Next(false) means the stream is dead (invalidate,
			// drop, or other terminal event). Returning terminates the loop and
			// closes the channel so the pipeline exits cleanly — an orchestrator
			// restart will reconnect.
			return
		}

		var raw bson.Raw
		if err := stream.Decode(&raw); err != nil {
			// Skip unparseable events rather than killing the stream, but log
			// so the loss isn't silent: this event is gone for good once a
			// later event's checkpoint is stored.
			a.log.Error("mongo/submodel: failed to decode change-stream event, dropping it", "error", err)
			continue
		}

		// The change is decoded here, once, and the decoded form is handed to
		// the mapping — measurement mode included. Decoding a second time just
		// to read the commit time would make the receive span report the cost
		// of measuring rather than the cost of the pipeline.
		var receivedAt time.Time
		if a.metrics != nil {
			receivedAt = time.Now()
		}
		ce, err := cdc.DecodeChangeEvent(raw)
		if err != nil {
			a.log.Error("mongo/submodel: failed to decode change event, dropping it", "error", err)
			continue
		}

		// CommitID is the change's unique clusterTime and the join key the
		// ordering harness matches its ground truth against; it also travels
		// on the published wire payload, so it is derived unconditionally —
		// the formatting is a cheap Sprintf of two integers. CommitTime is the
		// change's own oplog wall time; it feeds the measurement spans only,
		// so it stays behind the metrics guard.
		commitID := cdc.CommitIDFromClusterTime(ce.ClusterTime)
		var commitTime time.Time
		var reconstructStart time.Time
		if a.metrics != nil {
			commitTime = ce.Timestamp()
			reconstructStart = time.Now()
			// receive: change-stream record in hand → reconstruction starts.
			// That is the decode above and nothing else, so the span is small
			// by construction; the queueing it does not contain shows up in
			// handoff.
			a.recordSpan(measure.SpanReceive, commitTime, commitID, receivedAt, reconstructStart)
		}

		events, err := mapDecodedChangeEvents(ce, a.log, a.wholeEntity)
		if err != nil {
			a.log.Error("mongo/submodel: failed to map change-stream event, dropping it", "error", err)
			continue
		}

		if a.metrics != nil {
			// reconstruct: the mapping of the change into its events.
			a.recordSpan(measure.SpanReconstruct, commitTime, commitID, reconstructStart, time.Now())
		}

		resumeToken := stream.ResumeToken()
		// handoff begins when reconstruction is done and the source starts
		// handing the change's items to the pipeline; the span then covers the
		// time blocked on the channel (the source-side queue depth). Captured
		// only in measurement mode so the default path stays free of it.
		var handoffStart time.Time
		if a.metrics != nil {
			handoffStart = time.Now()
		}

		// A change that maps to zero events gets a checkpoint-only item so the
		// durable checkpoint advances even when there is nothing to publish
		// (no-op diff, drop/invalidate, etc.).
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
			a.recordHandoff(commitTime, commitID, handoffStart)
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
		a.recordHandoff(commitTime, commitID, handoffStart)
		prevToken = mirror.Checkpoint(resumeToken)
	}
}

// recordSpan records one span on a.metrics when metrics are enabled. It is a
// no-op in the default configuration (a.metrics nil), which is how the hot path
// stays free of timestamp bookkeeping.
func (a *Adapter) recordSpan(name measure.SpanName, commitTime time.Time, commitID string, begin, end time.Time) {
	if a.metrics == nil {
		return
	}
	a.metrics.RecordSpan(measure.Span{
		Name:       name,
		Source:     SourceName,
		CommitTime: commitTime,
		CommitID:   commitID,
		Begin:      begin,
		End:        end,
	})
}

// recordHandoff records the handoff span: the time the source spent blocked
// handing a change's items to the pipeline. It is the source-side queue depth —
// the pipeline was busy draining an earlier change while this source waited.
func (a *Adapter) recordHandoff(commitTime time.Time, commitID string, begin time.Time) {
	if a.metrics == nil {
		return
	}
	a.recordSpan(measure.SpanHandoff, commitTime, commitID, begin, time.Now())
}
