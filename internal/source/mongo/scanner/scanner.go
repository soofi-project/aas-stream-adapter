package scanner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// DefaultCollectionName is the submodel repository collection used by the
// BaSyx AAS Environment. Override via SOURCE_SM_COLLECTION (or
// SOURCE_COLLECTION) for the standalone submodel-service ("submodel-service").
const DefaultCollectionName = "submodel-repo"

// Config configures the MongoDB BasicEventElement scanner.
type Config struct {
	// URI is the MongoDB connection string. Required.
	URI string
	// DatabaseName overrides the database name from the URI.
	DatabaseName string
	// CollectionName defaults to DefaultCollectionName when empty.
	CollectionName string
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// mongoScanner implements scanner.BasicEventElementScanner for MongoDB.
// It fetches every submodel document, walks the full SME tree for
// BasicEventElements, and returns them alongside a clusterTime-based resume
// token captured from a short-lived change stream.
type mongoScanner struct {
	client *mongo.Client
	db     *mongo.Database
	coll   *mongo.Collection
	log    *slog.Logger

	mu               sync.Mutex
	lastScanCommitID string
}

// compile-time assertions
var _ scanner.BasicEventElementScanner = (*mongoScanner)(nil)
var _ scanner.CommitIDCapturer = (*mongoScanner)(nil)

// LastScanCommitID implements scanner.CommitIDCapturer: the server
// clusterTime captured just before Scan's token-capturing change stream was
// opened (see currentClusterTime), formatted like StreamItem.CommitID for a
// MongoDB source (cdc.CommitIDFromClusterTime). "" before the first Scan, or
// if the server did not report a $clusterTime (e.g. standalone deployment
// without replication) — the caller must not treat the watermark as seeded
// in that case.
func (s *mongoScanner) LastScanCommitID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastScanCommitID
}

// currentClusterTime returns the server's current clusterTime via the
// standard $clusterTime field every MongoDB command reply carries since 3.6
// (here obtained from a cheap "ping"), or false if the deployment does not
// report one. Deliberately not derived from the change-stream resume token
// itself: a resume token's _data is an internal, undocumented encoding not
// meant to be parsed by drivers.
func currentClusterTime(ctx context.Context, db *mongo.Database) (bson.Timestamp, bool) {
	raw, err := db.RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Raw()
	if err != nil {
		return bson.Timestamp{}, false
	}
	t, i, ok := raw.Lookup("$clusterTime", "clusterTime").TimestampOK()
	if !ok {
		return bson.Timestamp{}, false
	}
	return bson.Timestamp{T: t, I: i}, true
}

// New connects to MongoDB, pings it, and returns a mongoScanner.
func New(ctx context.Context, cfg Config) (*mongoScanner, error) {
	if cfg.URI == "" {
		return nil, errors.New("mongo/scanner: Config.URI is required")
	}
	dbName, err := cdc.ResolveDatabaseName(cfg.URI, cfg.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("mongo/scanner: %w", err)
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
		return nil, fmt.Errorf("mongo/scanner: connect: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/scanner: ping: %w", err)
	}

	db := client.Database(cfg.DatabaseName)
	coll := db.Collection(cfg.CollectionName)
	// A bounded mitigation, not a version check: MongoDB carries no BaSyx
	// schema marker at all, so the most that can be asserted is that a real
	// stored document still decodes through cdc.DecodeDocument — the same
	// normalisation Scan itself relies on to walk submodelElements. See
	// cdc.VerifyDocumentShape.
	if err := cdc.VerifyDocumentShape(ctx, coll, logger, func(doc bson.Raw) error {
		_, err := cdc.DecodeDocument(doc)
		return err
	}); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo/scanner: %w", err)
	}

	return &mongoScanner{
		client: client,
		db:     db,
		coll:   coll,
		log:    logger,
	}, nil
}

// Close releases the underlying MongoDB client. It is safe to call multiple
// times, including concurrently.
func (s *mongoScanner) Close() error {
	s.mu.Lock()
	client := s.client
	s.client = nil
	s.mu.Unlock()
	if client == nil {
		return nil
	}
	return client.Disconnect(context.Background())
}

// Scan implements scanner.BasicEventElementScanner.
//
// It captures the collection's current change-stream position, fetches every
// submodel document that carries a submodelElements array, decodes each into
// the normalised JSON-shaped map (cdc.DecodeDocument), and walks the full SME
// tree to collect BasicEventElements — including those nested inside
// SubmodelElementCollections/-Lists. The walk mirrors route.DiscoverFromSubmodel's
// sm.Descend traversal, so the startup scan and the live change stream agree on
// what counts as a discovered BEE.
//
// The token is the raw resume-token document ([]byte of {_data: ...}) as
// emitted by ChangeStream.ResumeToken — the same wire format the submodel
// source adapter produces as mirror.Checkpoint and accepts in Start
// (ResumeAfter), so the scan result can directly seed the change stream.
func (s *mongoScanner) Scan(ctx context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	// Capture the server's current clusterTime BEFORE the token-capturing
	// change stream below is even opened, so it is a safe (possibly
	// conservative) lower bound of the scan's position: any commit at or
	// before it is guaranteed to have been committed before the change
	// stream opened, and therefore reflected in the Find() below. Best
	// effort — a deployment that does not report $clusterTime (e.g. no
	// replication) just means LastScanCommitID stays "", so callers must
	// not treat the watermark as seeded (see scanner.CommitIDCapturer).
	seed, seeded := currentClusterTime(ctx, s.db)
	if seeded {
		s.mu.Lock()
		s.lastScanCommitID = cdc.CommitIDFromClusterTime(seed)
		s.mu.Unlock()
	} else {
		s.log.Warn("mongo/scanner: could not capture $clusterTime, route index barrier will not have a scan seed")
	}

	// Open a short-lived change stream purely to capture the current
	// position, BEFORE the find runs: replaying from this token re-delivers
	// at most changes the scan below already saw (harmless for idempotent
	// consumers), never misses one that arrived during the scan.
	stream, err := s.coll.Watch(ctx, mongo.Pipeline{})
	if err != nil {
		return nil, nil, fmt.Errorf("mongo/scanner: open change stream for token capture: %w", err)
	}
	defer stream.Close(ctx)

	tok := stream.ResumeToken()
	if len(tok) == 0 {
		// No postBatchResumeToken in the initial batch; force one getMore.
		// If TryNext consumes a real event its token still precedes the
		// find below, so the position remains safe.
		_ = stream.TryNext(ctx)
		if err := stream.Err(); err != nil {
			return nil, nil, fmt.Errorf("mongo/scanner: capture resume token: %w", err)
		}
		tok = stream.ResumeToken()
	}
	if len(tok) == 0 {
		return nil, nil, errors.New("mongo/scanner: could not capture change-stream resume token")
	}
	token := []byte(tok)

	// Server-side prefilter: only documents that carry a non-empty
	// submodelElements array. Whether any of those elements is a (possibly
	// nested) BasicEventElement is decided by the Go-side tree walk below —
	// MongoDB has no native recursive descent, and the array may nest
	// arbitrarily deep through SMC/SML `value` arrays.
	filter := bson.D{{
		Key: "submodelElements",
		Value: bson.D{
			{Key: "$exists", Value: true},
			{Key: "$ne", Value: bson.A{}},
		},
	}}
	docs, err := s.find(ctx, filter, seed, seeded)
	if err != nil {
		return nil, nil, err
	}

	discovered := make([]scanner.DiscoveredEventElement, 0)
	for _, doc := range docs {
		normalized, err := cdc.DecodeDocument(doc)
		if err != nil {
			s.log.Warn("mongo/scanner: skipping submodel: decode failed", "error", err)
			continue
		}
		submodelID, _ := normalized["id"].(string)
		if submodelID == "" {
			// cdc synthesises "id" from a string Mongo _id; a non-string _id
			// (e.g. ObjectID from a non-BaSyx writer) leaves it empty and we
			// cannot attribute BEEs to a submodel.
			s.log.Warn("mongo/scanner: skipping submodel: no string id")
			continue
		}
		walkBasicEventElements(normalized["submodelElements"], "", nil, func(path string, keys []aasref.Key, elem map[string]any, listSemanticID any) {
			d := elementToDiscovered(submodelID, elem, listSemanticID)
			d.EventElementIDShortPath = path
			d.EventElementKeys = keys
			discovered = append(discovered, d)
		})
	}

	return discovered, token, nil
}

// find runs the scan query and reads every document. With a seed it reads
// in a causally consistent session with majority read concern after the
// seed's cluster time, so the result holds every write at or before the
// seed. A cluster time is not a visibility guarantee on its own: it can
// cover a write whose oplog slot is reserved but not yet visible (an oplog
// hole), and a default read would miss it. The route index Maintainer skips
// replayed changes at or before the seed, because the scan is expected to
// hold them (#290), so such a write would otherwise lose its registration
// until the next restart. The server waits until its majority-committed
// snapshot reaches the seed. The cursor is drained inside the session, which
// its getMore calls need.
func (s *mongoScanner) find(ctx context.Context, filter any, seed bson.Timestamp, seeded bool) ([]bson.Raw, error) {
	coll := s.coll
	if seeded {
		sess, err := s.coll.Database().Client().StartSession(options.Session().SetCausalConsistency(true))
		if err != nil {
			return nil, fmt.Errorf("mongo/scanner: start session: %w", err)
		}
		defer sess.EndSession(context.Background())
		if err := sess.AdvanceOperationTime(&seed); err != nil {
			return nil, fmt.Errorf("mongo/scanner: advance operation time: %w", err)
		}
		coll = s.coll.Database().Collection(s.coll.Name(), options.Collection().SetReadConcern(readconcern.Majority()))
		ctx = mongo.NewSessionContext(ctx, sess)
	}
	cur, err := coll.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("mongo/scanner: find submodels: %w", err)
	}
	defer cur.Close(ctx)
	var docs []bson.Raw
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("mongo/scanner: decode submodel documents: %w", err)
	}
	return docs, nil
}

// walkBasicEventElements traverses the SubmodelElement tree rooted at v and
// calls visit for every BasicEventElement at top level or nested in
// SubmodelElementCollections and -Lists (whose children live under a `value`
// array) and in Entity statements. Operation variables are not descended, as
// on every other discovery path. It mirrors route.DiscoverFromSubmodel's
// walkElements traversal so the startup scan and the live change stream
// agree on which BEEs exist — including the visited element's own idShort path
// (AASd-128 brackets for SML children) and its typed key chain (one key per
// level, list items keyed by position), passed to visit alongside the element,
// and for a direct child of a SubmodelElementList the list's
// semanticIdListElement (AASd-115).
//
// v is expected to be the post-cdc.DecodeDocument normalised form: plain Go
// map/slice types with `modelType` synthesised from the Spring `_class` hint.
// A nil or non-array v (e.g. a submodel with no submodelElements) yields no
// visits. Leaves that are not BEEs (Property, Range, …) are not descended into.
func walkBasicEventElements(v any, prefix string, prefixKeys []aasref.Key, visit mapVisitor) {
	elems, ok := v.([]any)
	if !ok {
		return
	}
	for _, e := range elems {
		elem, ok := e.(map[string]any)
		if !ok {
			continue
		}
		path := prefix
		keys := prefixKeys
		if id, _ := elem["idShort"].(string); id != "" {
			if prefix == "" {
				path = id
			} else {
				path = prefix + "." + id
			}
			keys = appendKey(prefixKeys, aasref.Key{Type: mapKeyType(elem), Value: id})
		}
		descendMapElement(elem, path, keys, nil, visit)
	}
}

// mapVisitor receives each BasicEventElement with its idShort path, its typed
// key chain below the Submodel and, when the BEE is a direct child of a
// SubmodelElementList, that list's raw semanticIdListElement (nil otherwise).
type mapVisitor func(path string, keys []aasref.Key, elem map[string]any, listSemanticID any)

// appendKey returns prefix + k in a fresh slice, so sibling branches never
// share (and overwrite) one backing array.
func appendKey(prefix []aasref.Key, k aasref.Key) []aasref.Key {
	out := make([]aasref.Key, len(prefix), len(prefix)+1)
	copy(out, prefix)
	return append(out, k)
}

// mapKeyType is the key type of a decoded element: its (synthesised)
// modelType, or the abstract "SubmodelElement" when cdc could not classify it.
func mapKeyType(elem map[string]any) string {
	if mt, _ := elem["modelType"].(string); mt != "" {
		return mt
	}
	return aasref.GenericSubmodelElementKeyType
}

// descendMapElement dispatches one decoded element at its resolved path: BEEs
// are visited, containers are recursed into. SubmodelElementList children have
// no idShort of their own and are addressed as "parent[i]". listSemanticID is
// the semanticIdListElement of the list elem is a direct child of (nil when
// elem is not a list item): AASd-115 applies it to a first-level child only,
// so it is never passed further down.
func descendMapElement(elem map[string]any, path string, keys []aasref.Key, listSemanticID any, visit mapVisitor) {
	switch elem["modelType"] {
	case "BasicEventElement":
		visit(path, keys, elem, listSemanticID)
	case "SubmodelElementCollection":
		walkBasicEventElements(elem["value"], path, keys, visit)
	case "SubmodelElementList":
		children, ok := elem["value"].([]any)
		if !ok {
			return
		}
		for i, c := range children {
			child, ok := c.(map[string]any)
			if !ok {
				continue
			}
			descendMapElement(child, fmt.Sprintf("%s[%d]", path, i),
				appendKey(keys, aasref.Key{Type: mapKeyType(child), Value: fmt.Sprintf("%d", i)}), elem["semanticIdListElement"], visit)
		}
	case "Entity":
		walkBasicEventElements(elem["statements"], path, keys, visit)
	default:
		// Not a currently-recognized container shape. If it still carries a
		// "value" or "statements" array — the shape every known container
		// type above uses — a BaSyx version bump that renamed or
		// repackaged this element's Java class (so cdc's _class-based
		// modelType synthesis can't classify it) could be hiding
		// BasicEventElements nested inside it from this scan with zero
		// operator-visible signal, so warn instead of silently skipping.
		if _, ok := elem["value"].([]any); ok {
			slog.Default().Warn("mongo/scanner: submodel element has an unrecognized modelType but carries a value array; nested BasicEventElements may be missed",
				"modelType", elem["modelType"], "path", path)
		} else if _, ok := elem["statements"].([]any); ok {
			slog.Default().Warn("mongo/scanner: submodel element has an unrecognized modelType but carries a statements array; nested BasicEventElements may be missed",
				"modelType", elem["modelType"], "path", path)
		}
	}
}

// elementToDiscovered converts a decoded BasicEventElement map into a
// DiscoveredEventElement. listSemanticID is the raw semanticIdListElement of
// the list elem is a direct child of, nil otherwise.
func elementToDiscovered(submodelID string, elem map[string]any, listSemanticID any) scanner.DiscoveredEventElement {
	d := scanner.DiscoveredEventElement{
		SubmodelID: submodelID,
	}

	if v, ok := elem["messageTopic"].(string); ok {
		d.MessageTopic = v
	}
	// A bare string (older documents) and a Reference map both become the
	// canonical reference key the sink map matches against.
	d.MessageBroker = aasref.ReferenceKey(elem["messageBroker"])

	// AASd-115: a list item without a semanticId of its own has the list's
	// semanticIdListElement, as route.DiscoverFromSubmodel applies it.
	d.SemanticID = aasref.CanonicalReference(elem["semanticId"])
	if d.SemanticID == nil {
		d.SemanticID = aasref.CanonicalReference(listSemanticID)
	}
	// cdc.DecodeDocument has already mapped BaSyx Java's constant names
	// ("INPUT", "OFF") to the Part 1 literals.
	dir, _ := elem["direction"].(string)
	d.Direction = scanner.DirectionLiteral(dir)
	st, _ := elem["state"].(string)
	d.State = scanner.StateLiteral(st)

	if observed, ok := elem["observed"].(map[string]any); ok {
		target := aasref.ExtractObservedTarget(observed)
		d.ObservedKind = target.Kind
		d.ObservedTargetID = target.TargetID
		d.ObservedIDShortPath = target.Path
		if canonical := aasref.CanonicalReference(observed); canonical != nil {
			d.ObservedKeys = aasref.ReferenceKeys(canonical)
			d.ObservedSemanticID = aasref.CanonicalReference(canonical["referredSemanticId"])
		} else {
			d.ObservedKeys = aasref.ReferenceKeys(observed)
		}
	}

	return d
}
