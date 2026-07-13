//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// TestBasyxContract stands up the real BaSyx-Java aas-environment on the same
// MongoDB replica set the adapter taps, creates each entity type (AAS shell,
// Submodel, ConceptDescription) over the AAS Part 2 REST API, and asserts that
// the adapter publishes exactly one decoded event per element keyed by its id,
// whose payload carries the AAS id and is free of MongoDB/Spring metadata.
//
// Unlike the #49 controlled-insert test (which writes hand-built documents
// straight into Mongo), this is a true contract test: BaSyx owns the document
// shape, so the decode path (cdc reserved-key strip + id/modelType synthesis +
// enum normalization + jsonization) is exercised against what a real BaSyx
// server persists.
//
// Each entity runs in its own freshly-booted environment. Sharing one BaSyx +
// Mongo + Kafka across entities triggered a non-deterministic interaction
// (Kafka metadata staleness on the shared connection pool / MongoDB change
// streams on collections created mid-suite) that bit only the 2nd/3rd entity;
// per-entity isolation makes the contract deterministic and is still fast
// (BaSyx boots in ~10 s, each case runs in ~10 s).
func TestBasyxContract(t *testing.T) {
	for _, c := range basyxEntityCases() {
		c := c
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			nw := itest.StartNetwork(ctx, t)
			mongoURI := itest.StartMongoNetworked(ctx, t, nw)
			brokers := itest.StartKafka(ctx, t)
			basyxURL := itest.StartBasyxEnvironment(ctx, t, nw)
			runBasyxContractCase(ctx, t, c, mongoURI, brokers, basyxURL)
		})
	}
}

// basyxEntityCase describes one entity type's contract case: which Mongo
// collection the adapter must watch, which BaSyx REST endpoint creates it, how
// to build a valid create body for a given id, and how to build the matching
// source adapter.
type basyxEntityCase struct {
	name      string
	collName  string
	restPath  string
	entityID  string
	body      func(id string) string
	newSource func(ctx context.Context, mongoURI string) (closableSource, error)
}

func basyxEntityCases() []basyxEntityCase {
	return []basyxEntityCase{
		{
			name:      "aas",
			collName:   itest.BasyxAASCollection,
			restPath:  "/shells",
			entityID:  "https://example.com/aas/basyx-contract-aas",
			body:      aasBody,
			newSource: func(ctx context.Context, mongoURI string) (closableSource, error) {
				return aas.New(ctx, aas.Config{
					URI:            mongoURI,
					DatabaseName:   itest.BasyxDatabase,
					CollectionName: itest.BasyxAASCollection,
				})
			},
		},
		{
			name:      "submodel",
			collName:   itest.BasyxSubmodelCollection,
			restPath:  "/submodels",
			entityID:  "https://example.com/sm/basyx-contract-sm",
			body:      submodelBody,
			newSource: func(ctx context.Context, mongoURI string) (closableSource, error) {
				// BaSyx aas-environment persists submodels into "submodel-repo",
				// not the submodel adapter's "submodel-service" default, so the
				// collection must be passed explicitly.
				return submodel.New(ctx, submodel.Config{
					URI:            mongoURI,
					DatabaseName:   itest.BasyxDatabase,
					CollectionName: itest.BasyxSubmodelCollection,
				})
			},
		},
		{
			name:      "conceptdescription",
			collName:   itest.BasyxConceptDescriptionCollection,
			restPath:  "/concept-descriptions",
			entityID:  "https://example.com/cd/basyx-contract-cd",
			body:      cdBody,
			newSource: func(ctx context.Context, mongoURI string) (closableSource, error) {
				return conceptdescription.New(ctx, conceptdescription.Config{
					URI:            mongoURI,
					DatabaseName:   itest.BasyxDatabase,
					CollectionName: itest.BasyxConceptDescriptionCollection,
				})
			},
		},
	}
}

func runBasyxContractCase(ctx context.Context, t *testing.T, c basyxEntityCase, mongoURI, brokers, basyxURL string) {
	t.Helper()

	// Per-entity topics keep message counting isolated within the subtest.
	eventTopic := "basyx-contract-" + c.name
	cpTopic := "basyx-contract-cp-" + c.name
	itest.CreateTopic(t, brokers, eventTopic, 1)

	source, err := c.newSource(ctx, mongoURI)
	if err != nil {
		t.Fatalf("build %s source: %v", c.name, err)
	}
	p := startPipelineWithSource(ctx, t, source, brokers, eventTopic, cpTopic)

	// The source live-tails (no backfill), so a create before the change stream
	// opens is missed. Retry a throwaway create (distinct id per attempt
	// guarantees a fresh insert → a change event each poll) until an event lands.
	// The errCh check surfaces an early pipeline death (e.g. a publish error)
	// immediately instead of hanging the full warmup timeout in silence.
	itest.Eventually(t, 120*time.Second, func() error {
		select {
		case err := <-p.errCh:
			return fmt.Errorf("%s pipeline exited before warmup completed: %v", c.name, err)
		default:
		}
		warmupID := fmt.Sprintf("%s-warmup-%d", c.entityID, time.Now().UnixNano())
		if err := itest.CreateViaBasyx(basyxURL, c.restPath, warmupID, []byte(c.body(warmupID))); err != nil {
			return fmt.Errorf("warmup create via basyx: %w", err)
		}
		_, err := itest.TryReadOneKafkaMessage(brokers, eventTopic, time.Second)
		return err
	})

	// Create the real element through BaSyx's REST API; the stream is now live.
	if err := itest.CreateViaBasyx(basyxURL, c.restPath, c.entityID, []byte(c.body(c.entityID))); err != nil {
		t.Fatalf("create %s via basyx: %v", c.name, err)
	}

	// Wait until the event keyed by the element id is delivered.
	msg := itest.FindKafkaMessageByKey(t, brokers, eventTopic, c.entityID, 30*time.Second)

	// Drain to prove the element was delivered exactly once (no duplicate).
	msgs := itest.DrainKafkaMessages(t, brokers, eventTopic, 3*time.Second)
	if n := countKey(msgs, c.entityID); n != 1 {
		t.Errorf("%s delivered %d times, want exactly 1", c.entityID, n)
	}

	// Decoded delivery: the published IDTA payload carries the element id and
	// the embedded AAS object, which must be free of Mongo/Spring metadata.
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		t.Fatalf("decode IDTA payload: %v", err)
	}
	if got := event.ObservableReferenceID(payload.ObservableReference); got != c.entityID {
		t.Errorf("ObservableReference = %s, want %s", got, c.entityID)
	}
	if payload.SourceSemanticID == "" {
		t.Error("SourceSemanticID is empty, want the change-type IRI")
	}
	entity, ok := payload.Payload.(map[string]any)
	if !ok {
		t.Fatalf("embedded %s payload is %T, want map[string]any", c.name, payload.Payload)
	}
	if entity["id"] != c.entityID {
		t.Errorf("payload id = %v, want %q", entity["id"], c.entityID)
	}
	if _, ok := entity["_id"]; ok {
		t.Errorf("published %s payload leaked MongoDB _id", c.name)
	}
	if _, ok := entity["_class"]; ok {
		t.Errorf("published %s payload leaked Spring _class", c.name)
	}
	verifyNormalizedElements(t, entity)

	// Verify the real document shape BaSyx persists, confirming the cdc decode
	// assumptions hold against a live BaSyx server (see TODO(#86) in cdc.go).
	verifyPersistedShape(ctx, t, mongoURI, c.collName, c.entityID)
}

// verifyPersistedShape reads the document BaSyx actually wrote and asserts the
// shape the cdc decode path relies on: _id is the IRI string (not an ObjectID),
// the Spring _class type hint is present at the root, and the AAS payload lives
// at the document root rather than nested under a custom field. The full
// document is logged so the persisted shape is captured in the test output.
//
// Note: BaSyx stores the entity id as the Mongo _id and does NOT write a
// separate "id" field; DecodeDocument restores it from _id (see cdc.go). That
// is why the assertions check idShort (payload-at-root) rather than a root id.
func verifyPersistedShape(ctx context.Context, t *testing.T, mongoURI, collName, id string) {
	t.Helper()

	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		t.Fatalf("connect to basyx mongo: %v", err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()

	var raw bson.Raw
	if err := client.Database(itest.BasyxDatabase).Collection(collName).
		FindOne(ctx, bson.M{"_id": id}).Decode(&raw); err != nil {
		t.Fatalf("read BaSyx-persisted %s document: %v", collName, err)
	}

	ext, _ := bson.MarshalExtJSONIndent(raw, true, true, "", "  ")
	t.Logf("BaSyx persisted %s document shape (%s):\n%s", id, collName, string(ext))

	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode persisted %s document: %v", collName, err)
	}

	// _id is the IRI string. cdc.ChangeEvent declares DocumentKey.ID as a
	// string and DecodeDocument restores "id" from it; an ObjectID _id here
	// would break both (see the note in cdc.go).
	if _, ok := doc["_id"].(string); !ok {
		t.Errorf("persisted _id is %T, want string IRI — cdc string-_id assumption broken", doc["_id"])
	}

	// _class is the Spring Data type hint the reserved-key strip removes.
	if class, _ := doc["_class"].(string); class == "" {
		t.Errorf("persisted %s document has no Spring _class at root", collName)
	}

	// AAS payload at the document root (idShort), not nested under a custom
	// field — resolves the payload-nesting concern behind TODO(#86) in cdc.go.
	if idShort, _ := doc["idShort"].(string); idShort == "" {
		t.Errorf("persisted %s document has no idShort at root — payload may be nested", collName)
	}
	if _, hasRootID := doc["id"]; hasRootID {
		t.Errorf("persisted %s document unexpectedly carries a root id — BaSyx is expected to store id only as _id", collName)
	}
}

// verifyNormalizedElements asserts that nested submodelElements in the published
// payload were cleaned up by the cdc decode path against a real BaSyx server:
// each element carries a synthesized modelType (BaSyx persists none on nested
// elements) and no Spring _class leaked, and the BaSyx-Java enum names are
// translated back to spec form — DataTypeDefXsd valueType to xs:int (not "INT")
// and the lowercase Direction/StateOfEvent to input/on (not "INPUT"/"ON").
// Entities without submodelElements (aas, cd) are a no-op.
func verifyNormalizedElements(t *testing.T, entity map[string]any) {
	t.Helper()

	elems, ok := entity["submodelElements"].([]any)
	if !ok {
		return
	}
	byIDShort := make(map[string]map[string]any, len(elems))
	for i, e := range elems {
		el, ok := e.(map[string]any)
		if !ok {
			t.Errorf("submodelElements[%d] is %T, want object", i, e)
			continue
		}
		if mt, _ := el["modelType"].(string); mt == "" {
			t.Errorf("submodelElements[%d] has no modelType — synthesis from _class failed", i)
		}
		if _, leaked := el["_class"]; leaked {
			t.Errorf("submodelElements[%d] leaked Spring _class", i)
		}
		if id, _ := el["idShort"].(string); id != "" {
			byIDShort[id] = el
		}
	}

	// Exact enum round-trips: BaSyx stored these as Java names (INT, INPUT, ON);
	// the decode path must yield the spec values.
	if p := byIDShort["ContractProp"]; p != nil && p["valueType"] != "xs:int" {
		t.Errorf("ContractProp valueType = %v, want xs:int (DataTypeDefXsd round-trip)", p["valueType"])
	}
	if ev := byIDShort["ContractEvent"]; ev != nil {
		if ev["direction"] != "input" {
			t.Errorf("ContractEvent direction = %v, want input (Direction round-trip)", ev["direction"])
		}
		if ev["state"] != "on" {
			t.Errorf("ContractEvent state = %v, want on (StateOfEvent round-trip)", ev["state"])
		}
	}
}

// countKey counts how many drained messages carry the given Kafka key.
func countKey(msgs []kafkago.Message, key string) int {
	n := 0
	for _, m := range msgs {
		if string(m.Key) == key {
			n++
		}
	}
	return n
}

// aasBody, submodelBody and cdBody build valid AAS Part 2 JSON create bodies
// for BaSyx's REST API, parameterized by id. They contain no MongoDB (_id) or
// Spring (_class) metadata — those are added by BaSyx on persist and must be
// stripped by the decode path on the way out.

func aasBody(id string) string {
	return fmt.Sprintf(`{
  "modelType": "AssetAdministrationShell",
  "id": %q,
  "idShort": "BasyxContractShell",
  "assetInformation": {
    "assetKind": "Instance",
    "globalAssetId": "https://example.com/asset/basyx-contract"
  },
  "submodels": []
}`, id)
}

func submodelBody(id string) string {
	// Carries nested SubmodelElements so the contract test exercises the decode
	// path BaSyx's Java-class mirror actually stresses: nested elements have no
	// modelType (only _class) and enum values are Java names (valueType "INT",
	// not "xs:int"). Without modelType synthesis + enum normalization this body
	// fails to decode ("submodelElements[0]: required property modelType is
	// missing"). See #66 and
	// docs/knowledge/findings/mongodb/serialisierung-grundstruktur.md.
	return fmt.Sprintf(`{
  "modelType": "Submodel",
  "id": %q,
  "idShort": "BasyxContractSubmodel",
  "submodelElements": [
    {"modelType":"Property","idShort":"ContractProp","valueType":"xs:int","value":"42"},
    {"modelType":"MultiLanguageProperty","idShort":"ContractMlp","value":[{"language":"en","text":"hi"}]},
    {"modelType":"Range","idShort":"ContractRange","valueType":"xs:int","min":"1","max":"9"},
    {"modelType":"BasicEventElement","idShort":"ContractEvent",
     "observed":{"type":"ModelReference","keys":[{"type":"Submodel","value":%q}]},
     "direction":"input","state":"on"}
  ]
}`, id, id)
}

func cdBody(id string) string {
	return fmt.Sprintf(`{
  "modelType": "ConceptDescription",
  "id": %q,
  "idShort": "BasyxContractCD"
}`, id)
}
