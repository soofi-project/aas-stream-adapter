package ordering

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// MongoDB server error codes used below.
const (
	codeNamespaceNotFound = 26
	codeNamespaceExists   = 48
)

// Truth records the database's commit sequence: the value the probe element
// held after each commit, in oplog order.
//
// It is deliberately an independent reader rather than a tap on the adapter.
// The change stream's delivery order *is* the oplog order, so no arm can
// influence it, and the sequence it produces is the yardstick both arms are
// measured against.
//
// The post-image is requested with options.Required, not UpdateLookup. That
// difference is the whole reason this reader qualifies as truth: UpdateLookup
// re-reads the current document *after* the fact, so under concurrency it can
// return a later write's value for an earlier commit — precisely the error the
// measurement is looking for elsewhere. options.Required delivers the image the
// storage engine recorded for that commit, so each entry is the value of that
// commit and no other.
type Truth struct {
	client      *mongo.Client
	coll        *mongo.Collection
	submodelID  string
	elementPath string

	stream *mongo.ChangeStream
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	entries []TruthEntry
	err     error
}

// NewTruth connects to MongoDB and makes sure the observed collection records
// post-images. It does not open the stream yet — see Start.
func NewTruth(ctx context.Context, cfg Config) (*Truth, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(cfg.MongoURI))
	if err != nil {
		return nil, fmt.Errorf("ordering: mongo connect: %w", err)
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("ordering: mongo ping: %w", err)
	}
	db := client.Database(cfg.MongoDatabase)
	if err := enablePostImages(ctx, db, cfg.MongoCollection); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	return &Truth{
		client:      client,
		coll:        db.Collection(cfg.MongoCollection),
		submodelID:  cfg.SubmodelID,
		elementPath: cfg.ElementPath,
	}, nil
}

// enablePostImages turns changeStreamPreAndPostImages on for the collection.
//
// Reimplemented here rather than imported from internal/source/mongo/cdc: the
// evaluation module treats the adapter as a black box and must not link its
// internals. The lazy-collection dance is not optional — Spring Data creates
// its collections on first write, so collMod fails with NamespaceNotFound
// against a repository that has not been written to yet.
func enablePostImages(ctx context.Context, db *mongo.Database, collection string) error {
	enabled := bson.D{{Key: "enabled", Value: true}}
	collMod := bson.D{
		{Key: "collMod", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: enabled},
	}
	err := db.RunCommand(ctx, collMod).Err()
	if err == nil {
		return nil
	}
	if !isServerErrorCode(err, codeNamespaceNotFound) {
		return fmt.Errorf("ordering: enable post-images on %s.%s: %w", db.Name(), collection, err)
	}
	create := bson.D{
		{Key: "create", Value: collection},
		{Key: "changeStreamPreAndPostImages", Value: enabled},
	}
	err = db.RunCommand(ctx, create).Err()
	if err == nil {
		return nil
	}
	if isServerErrorCode(err, codeNamespaceExists) {
		if err := db.RunCommand(ctx, collMod).Err(); err != nil {
			return fmt.Errorf("ordering: enable post-images on %s.%s: %w", db.Name(), collection, err)
		}
		return nil
	}
	return fmt.Errorf("ordering: create %s.%s with post-images: %w", db.Name(), collection, err)
}

func isServerErrorCode(err error, code int32) bool {
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return ce.Code == code
	}
	var we mongo.WriteException
	if errors.As(err, &we) && we.WriteConcernError != nil && int32(we.WriteConcernError.Code) == code {
		return true
	}
	return false
}

// Start opens the change stream and begins recording in the background. The
// stream is opened before any load runs, so nothing the writer commits can be
// missed.
func (t *Truth) Start(ctx context.Context) error {
	// Only the probe submodel: every other document in the repository is
	// noise, and at evaluation scale there is a great deal of it.
	pipeline := mongo.Pipeline{{{Key: "$match", Value: bson.D{
		{Key: "documentKey._id", Value: t.submodelID},
	}}}}
	opts := options.ChangeStream().SetFullDocument(options.Required)

	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stream, err := t.coll.Watch(streamCtx, pipeline, opts)
	if err != nil {
		cancel()
		return fmt.Errorf("ordering: open ground-truth change stream on %s: %w", t.coll.Name(), err)
	}
	t.stream = stream
	t.cancel = cancel
	t.done = make(chan struct{})
	go t.consume(streamCtx)
	return nil
}

// consume appends the probe value of every commit, in stream order.
// commitID formats the oplog entry's unique clusterTime ({seconds, increment})
// the same way the adapter does, so both sides of the span join agree on the
// key.
func commitID(ts bson.Timestamp) string {
	return fmt.Sprintf("%d_%d", ts.T, ts.I)
}

func (t *Truth) consume(ctx context.Context) {
	defer close(t.done)
	for t.stream.Next(ctx) {
		// Stamped before Decode, not after: Decode is this reader's own work,
		// and time spent in it belongs to the reader's delay rather than to the
		// commit-to-broker interval being measured. Taking it first keeps that
		// work on the conservative side of the figure.
		at := time.Now()
		var ev struct {
			// bson.D, not map[string]any: the driver decodes embedded
			// documents and arrays into bson.D/bson.A, which
			// probeValueFromDocument normalises. Decoding straight into a map
			// would only push the same problem one level down.
			FullDocument bson.D `bson:"fullDocument"`
			// OperationType tells a delete from a lost post-image: a delete has
			// no post-image by definition, while every other event should.
			OperationType string `bson:"operationType"`
			// WallTime is the server's own instant for the oplog entry
			// (MongoDB 6.0+). It is a foreign clock — see TruthEntry — and is
			// carried only to bound how far At lags the commit.
			WallTime time.Time `bson:"wallTime"`
			// ClusterTime is the oplog entry's unique id ({seconds, increment}).
			// It is the exact span-join key: two commits within one wall-time
			// millisecond still differ in the increment, which is routine at
			// sweep concurrency.
			ClusterTime bson.Timestamp `bson:"clusterTime"`
		}
		if err := t.stream.Decode(&ev); err != nil {
			t.fail(fmt.Errorf("ordering: decode change event: %w", err))
			return
		}
		if ev.FullDocument == nil {
			// A delete has no post-image by definition, and the delete
			// workload's terminal submodel delete is the one such event this
			// harness legitimately produces — it is not a probe-value commit,
			// since every committed value has already been recorded. So it is
			// skipped. Any other nil post-image — a commit whose image the
			// server could not supply — would break the one-entry-per-commit
			// contract and is recorded as a failure rather than skipped.
			if ev.OperationType != "delete" {
				t.fail(errors.New("ordering: change event carried no post-image — is changeStreamPreAndPostImages still enabled?"))
				return
			}
			continue
		}
		probe, ok, err := probeFromDocument(ev.FullDocument, t.elementPath)
		if err != nil {
			t.fail(err)
			return
		}
		if !ok {
			continue
		}
		t.mu.Lock()
		t.entries = append(t.entries, TruthEntry{
			Value:    probe.Value,
			At:       at,
			DBTime:   ev.WallTime,
			CommitID: commitID(ev.ClusterTime),
			Path:     probe.Path,
		})
		t.mu.Unlock()
	}
	if err := t.stream.Err(); err != nil && ctx.Err() == nil {
		t.fail(fmt.Errorf("ordering: ground-truth change stream: %w", err))
	}
}

func (t *Truth) fail(err error) {
	t.mu.Lock()
	if t.err == nil {
		t.err = err
	}
	t.mu.Unlock()
}

// Entries returns the timestamped commit sequence recorded so far, in oplog
// order.
func (t *Truth) Entries() []TruthEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]TruthEntry(nil), t.entries...)
}

// Values returns the commit sequence recorded so far, in oplog order. It is the
// projection the ordering analysis works in; the latency join needs Entries.
func (t *Truth) Values() []int64 {
	return truthValues(t.Entries())
}

// Err reports the first failure the recorder hit, if any. A run whose ground
// truth failed has no yardstick and must not be reported.
func (t *Truth) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// Close stops the stream and disconnects.
func (t *Truth) Close(ctx context.Context) error {
	if t.cancel != nil {
		t.cancel()
		<-t.done
		_ = t.stream.Close(context.WithoutCancel(ctx))
	}
	return t.client.Disconnect(ctx)
}

// probeFromDocument reads the probe element's value, and the path it sat under,
// out of a submodel post-image. The stored shape is Spring Data's Java class
// image rather than AAS JSON, but the element list and the idShort/value fields
// are the same, so the IDTA payload reader applies once the BSON types are
// normalised.
//
// The path comes for free and is the reason this returns a Probe: the
// post-image is the document as that commit left it, so where the element sat
// *in it* is where it sat at that commit. Nothing is queried back, which is
// what makes it usable as the yardstick for addressing — a re-read would answer
// with the structure of now.
func probeFromDocument(doc any, elementPath string) (Probe, bool, error) {
	normalised, _ := normalizeBSON(doc).(map[string]any)
	if normalised == nil {
		return Probe{}, false, fmt.Errorf("ordering: post-image is %T, not a document", doc)
	}
	return extractIDTA(map[string]any{"payload": normalised}, elementPath)
}

// normalizeBSON rewrites the driver's BSON types into the plain Go types the
// payload readers work in.
//
// Not cosmetic: decoding a fullDocument into an `any` gives bson.D for embedded
// documents and bson.A for arrays, and both are *defined* types, so
// `v.([]any)` and `v.(map[string]any)` fail on them. Without this the reader
// would find no element in any real commit and the ground truth would come back
// empty — a failure that looks like a misconfigured collection rather than a
// decoding bug.
func normalizeBSON(v any) any {
	switch t := v.(type) {
	case bson.D:
		m := make(map[string]any, len(t))
		for _, e := range t {
			m[e.Key] = normalizeBSON(e.Value)
		}
		return m
	case bson.M:
		m := make(map[string]any, len(t))
		for k, val := range t {
			m[k] = normalizeBSON(val)
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, val := range t {
			m[k] = normalizeBSON(val)
		}
		return m
	case bson.A:
		a := make([]any, len(t))
		for i, e := range t {
			a[i] = normalizeBSON(e)
		}
		return a
	case []any:
		a := make([]any, len(t))
		for i, e := range t {
			a[i] = normalizeBSON(e)
		}
		return a
	default:
		return v
	}
}
