package scanner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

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
// It captures the current cluster time via isMaster, runs an aggregation
// pipeline that unwinds submodelElements and filters for BasicEventElements
// (by _class), decodes each element, and returns the discovered elements
// alongside the cluster time as the resume token.
func (s *mongoScanner) Scan(ctx context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	var isMaster bson.M
	if err := s.db.RunCommand(ctx, bson.D{{"isMaster", 1}}).Decode(&isMaster); err != nil {
		return nil, nil, fmt.Errorf("mongo/scanner: isMaster: %w", err)
	}
	raw, ok := isMaster["operationTime"].(bson.Timestamp)
	if !ok {
		return nil, nil, errors.New("mongo/scanner: isMaster response missing operationTime")
	}
	token := raw

	pipeline := mongo.Pipeline{
		{{"$unwind", bson.D{{"path", "$submodelElements"}}}},
		{{"$match", bson.D{{"submodelElements._class", bson.D{{"$regex", "DefaultBasicEventElement$"}}}}}},
		{{"$project", bson.D{
			{"_id", 0},
			{"submodelId", "$_id"},
			{"element", "$submodelElements"},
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
		d.MessageBroker = extractReferenceID(ref)
	}

	if semID := extractSemanticID(elem); semID != "" {
		s := semID
		d.ObservableSemanticID = &s
	}

	if observed, ok := elem["observed"].(map[string]any); ok {
		if path := extractObservedPath(observed); path != "" {
			d.ObservedIDShortPath = path
		}
		if semID := extractReferenceSemanticID(observed); semID != "" {
			d.ObservedSemanticID = &semID
		}
	}

	return d
}

// extractObservedPath reads the AAS Reference's keys and returns the idShort
// path (key values joined by "."), skipping the Submodel-level key.
func extractObservedPath(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		val, _ := key["value"].(string)
		if val == "" {
			continue
		}
		if keyType, _ := key["type"].(string); keyType == "Submodel" {
			continue
		}
		parts = append(parts, val)
	}
	return strings.Join(parts, ".")
}

// extractReferenceID serialises an AAS Reference map to a single-string
// identifier. If the reference has a GlobalReference-type key, that key's
// value is returned; otherwise the entire keys array is joined with "/".
func extractReferenceID(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok || len(rawKeys) == 0 {
		return ""
	}
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		kt, _ := key["type"].(string)
		if kt == "GlobalReference" {
			if v, ok := key["value"].(string); ok {
				return v
			}
		}
	}
	var vals []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		if v, ok := key["value"].(string); ok {
			vals = append(vals, v)
		}
	}
	return strings.Join(vals, "/")
}

// extractReferenceSemanticID reads the referredSemanticId from a Reference map.
func extractReferenceSemanticID(ref map[string]any) string {
	semID, ok := ref["referredSemanticId"].(map[string]any)
	if !ok {
		return ""
	}
	return extractReferenceID(semID)
}

// extractSemanticID reads the semanticId from an AAS element map.
func extractSemanticID(elem map[string]any) string {
	semID, ok := elem["semanticId"].(map[string]any)
	if !ok {
		return ""
	}
	return extractReferenceID(semID)
}
