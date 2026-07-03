package scanner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// DefaultCollectionName is the default MongoDB collection for submodels.
const DefaultCollectionName = "submodel-service"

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
// It scans the submodel collection for BasicEventElements using an
// aggregation pipeline and returns them alongside a clusterTime-based
// resume token.
type mongoScanner struct {
	client *mongo.Client
	db     *mongo.Database
	coll   *mongo.Collection
	log    *slog.Logger
}

// compile-time assertion
var _ scanner.BasicEventElementScanner = (*mongoScanner)(nil)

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
	return &mongoScanner{
		client: client,
		db:     db,
		coll:   db.Collection(cfg.CollectionName),
		log:    logger,
	}, nil
}

// Scan implements scanner.BasicEventElementScanner.
//
// It captures the collection's current change-stream position, runs an
// aggregation pipeline that unwinds submodelElements and filters for
// BasicEventElements (by _class), decodes each element, and returns the
// discovered elements alongside the pre-scan position as the resume token.
//
// The token is the raw resume-token document ([]byte of {_data: ...}) as
// emitted by ChangeStream.ResumeToken — the same wire format the submodel
// source adapter produces as mirror.Checkpoint and accepts in Start
// (ResumeAfter), so the scan result can directly seed the change stream.
func (s *mongoScanner) Scan(ctx context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	// Open a short-lived change stream purely to capture the current
	// position, BEFORE the aggregation runs: replaying from this token
	// re-delivers at most changes the scan below already saw (harmless for
	// idempotent consumers), never misses one that arrived during the scan.
	stream, err := s.coll.Watch(ctx, mongo.Pipeline{})
	if err != nil {
		return nil, nil, fmt.Errorf("mongo/scanner: open change stream for token capture: %w", err)
	}
	defer stream.Close(ctx)

	tok := stream.ResumeToken()
	if len(tok) == 0 {
		// No postBatchResumeToken in the initial batch; force one getMore.
		// If TryNext consumes a real event its token still precedes the
		// aggregation below, so the position remains safe.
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

	pipeline := mongo.Pipeline{
		{{Key: "$unwind", Value: bson.D{{Key: "path", Value: "$submodelElements"}}}},
		{{Key: "$match", Value: bson.D{{Key: "submodelElements._class", Value: bson.D{{Key: "$regex", Value: "DefaultBasicEventElement$"}}}}}},
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 0},
			{Key: "submodelId", Value: "$_id"},
			{Key: "element", Value: "$submodelElements"},
		}}},
	}

	cur, err := s.coll.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, nil, fmt.Errorf("mongo/scanner: aggregate: %w", err)
	}
	defer cur.Close(ctx)

	var aggResults []struct {
		SubmodelID string   `bson:"submodelId"`
		Element    bson.Raw `bson:"element"`
	}
	if err := cur.All(ctx, &aggResults); err != nil {
		return nil, nil, fmt.Errorf("mongo/scanner: decode aggregation results: %w", err)
	}

	discovered := make([]scanner.DiscoveredEventElement, 0, len(aggResults))
	for _, r := range aggResults {
		elem, err := cdc.DecodeDocument(r.Element)
		if err != nil {
			s.log.Warn("mongo/scanner: skipping BasicEventElement: decode failed",
				"submodelId", r.SubmodelID,
				"error", err,
			)
			continue
		}
		d := elementToDiscovered(r.SubmodelID, elem)
		discovered = append(discovered, d)
	}

	return discovered, token, nil
}

// elementToDiscovered converts a decoded BasicEventElement map into a
// DiscoveredEventElement.
func elementToDiscovered(submodelID string, elem map[string]any) scanner.DiscoveredEventElement {
	d := scanner.DiscoveredEventElement{
		SubmodelID: submodelID,
	}

	if v, ok := elem["messageTopic"].(string); ok {
		d.MessageTopic = v
	}
	if v, ok := elem["messageBroker"].(string); ok {
		d.MessageBroker = v
	} else if ref, ok := elem["messageBroker"].(map[string]any); ok {
		d.MessageBroker = aasref.ExtractReferenceID(ref)
	}

	if semID := aasref.ExtractSemanticID(elem); semID != "" {
		s := semID
		d.ObservableSemanticID = &s
	}

	if observed, ok := elem["observed"].(map[string]any); ok {
		if path := aasref.ExtractObservedPath(observed); path != "" {
			d.ObservedIDShortPath = path
		}
		if semID := aasref.ExtractReferenceSemanticID(observed); semID != "" {
			d.ObservedSemanticID = &semID
		}
	}

	return d
}
