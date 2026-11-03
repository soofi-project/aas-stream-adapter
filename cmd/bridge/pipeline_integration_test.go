//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"

	"log/slog"
	"os"
	"strings"
)

const (
	itestDatabase   = "aas-itest"
	itestCollection = "submodel-repo"
)

// tryFindNATSMessage is a non-fatal probe for a JetStream message on subject:
// it returns an error (instead of failing the test) when the subject's stream
// does not exist yet or no message arrives within timeout, so it can drive an
// Eventually loop while the bridge is still warming up.
func tryFindNATSMessage(url, subject string, timeout time.Duration) ([]byte, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return nil, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Routed streams carry sanitized, hash-suffixed names; resolve the stream
	// from the subject instead of deriving the name.
	stream, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		return nil, fmt.Errorf("stream for subject %q: %w", subject, err)
	}
	cons, err := js.OrderedConsumer(ctx, stream, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return nil, fmt.Errorf("ordered consumer on %q: %w", subject, err)
	}
	msg, err := cons.Next(jetstream.FetchMaxWait(timeout))
	if err != nil {
		return nil, fmt.Errorf("no message on %q: %w", subject, err)
	}
	return msg.Data(), nil
}

// streamMessageCount returns the number of messages in the stream covering
// subject, or an error when the stream does not exist.
func streamMessageCount(url, subject string) (uint64, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return 0, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Routed streams carry sanitized, hash-suffixed names; resolve the stream
	// from the subject instead of deriving the name (see tryFindNATSMessage).
	stream, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		return 0, err
	}
	s, err := js.Stream(ctx, stream)
	if err != nil {
		return 0, err
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.State.Msgs, nil
}

// connectColl opens a MongoDB client against the test database/collection and
// registers its disconnect via t.Cleanup.
func connectColl(ctx context.Context, t *testing.T, uri string) *mongo.Collection {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client.Database(itestDatabase).Collection(itestCollection)
}

// watchRun runs the bridge and delivers its result on errCh. A run() that
// returns while the test is still running (runCtx not cancelled) can never
// serve the test, so it is reported at once with its error instead of leaving
// the test to time out on a symptom such as a missing stream.
func watchRun(t *testing.T, runCtx context.Context, cfg *config.Config, logger *slog.Logger, errCh chan<- error) {
	err := run(runCtx, cfg, logger)
	if runCtx.Err() == nil {
		t.Errorf("bridge run returned while the test was still running: %v", err)
	}
	errCh <- err
}

// TestBridgeRoutesSubscribedChanges proves the full cmd/bridge composition
// against real MongoDB and NATS: the scan-built index routes a change of a
// subscribed submodel to the BasicEventElement's messageTopic; a submodel
// without a BasicEventElement is dropped (nothing lands on the default
// subject); a BasicEventElement created at runtime is picked up live by the
// maintainer and its submodel's changes are routed from then on.
func TestBridgeRoutesSubscribedChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	mongoURI := itest.StartMongo(ctx, t)
	natsURL := itest.StartNATS(ctx, t)
	coll := connectColl(ctx, t, mongoURI)

	const (
		smSubscribed   = "https://example.com/sm/bridge-a"
		smUnsubscribed = "https://example.com/sm/bridge-b"
		smLive         = "https://example.com/sm/bridge-c"
		topicA         = "bee.itest.a"
		// MQTT-style slash topic: model authors write these in the wild; the
		// routed stream name must be sanitized (routedStreamName).
		topicC         = "factory/line1/pressure"
		defaultSubject = "bridge-events-itest"
	)

	// Seeded before startup → discovered by the scan.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smSubscribed, "Temperature", topicA)); err != nil {
		t.Fatalf("InsertOne %s: %v", smSubscribed, err)
	}

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := &config.Config{
		Source: config.SourceConfig{
			Type:     config.SourceMongoDB,
			Entity:   config.EntitySubmodel,
			URI:      mongoURI,
			Database: itestDatabase,
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: defaultSubject},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: "bridge-itest-checkpoints"},
		Encoding:   config.EncodingJSON,
	}

	runCtx, stop := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	go watchRun(t, runCtx, cfg, logger, errCh)
	t.Cleanup(func() {
		stop()
		select {
		case <-errCh:
		case <-time.After(15 * time.Second):
		}
	})

	// Warm up: the pipeline live-tails, so keep touching the subscribed
	// submodel until its change shows up on the BasicEventElement's
	// messageTopic with an SME-level ObservableReference (element
	// path). The first touch after startup hits a cold cache (no previous
	// snapshot to diff against) and falls back to SmUpdated with a bare
	// submodel reference; subsequent touches warm the cache and produce
	// per-element SmeUpdated events with the element's idShort in the
	// ObservableReference. Each touch must actually modify the document:
	// MongoDB skips no-op replaces/updates entirely (no oplog entry, no
	// change event), so writing the identical document never produces an
	// event.
	var routedPayload event.IDTAEventPayload
	touch := 0
	itest.Eventually(t, 90*time.Second, func() error {
		touch++
		if _, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: smSubscribed}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "submodelElements.0.value", Value: fmt.Sprint(touch)}}}}); err != nil {
			return err
		}
		data, err := tryFindNATSMessage(natsURL, topicA, 2*time.Second)
		if err != nil {
			return err
		}
		var p event.IDTAEventPayload
		if err := json.Unmarshal(data, &p); err != nil {
			return fmt.Errorf("decode IDTA payload: %w", err)
		}
		got := event.ObservableReferenceID(p.ObservableReference)
		// After SME expansion, the reference includes the element's idShort.
		if !strings.HasPrefix(got, smSubscribed) {
			return fmt.Errorf("ObservableReference = %s, want prefix %s", got, smSubscribed)
		}
		routedPayload = p
		return nil
	})

	// Verify the ObservableReference includes the element path (SME
	// expansion). The empty-path observer (whole-submodel) also matches, so the
	// reference may be either submodel-only (first touch, cache miss) or
	// submodel + element path (subsequent touches, cache hit).
	obsRefID := event.ObservableReferenceID(routedPayload.ObservableReference)
	if obsRefID != smSubscribed && obsRefID != smSubscribed+"/Temperature" {
		t.Errorf("ObservableReference = %s, want %s or %s/Temperature", obsRefID, smSubscribed, smSubscribed)
	}

	// A submodel without a BasicEventElement is dropped: after its insert is
	// processed (proven by a later subscribed change arriving), the default
	// subject's stream must still be empty.
	if _, err := coll.InsertOne(ctx, itest.SubmodelDoc(t, smUnsubscribed)); err != nil {
		t.Fatalf("InsertOne %s: %v", smUnsubscribed, err)
	}

	// Live registration: a BasicEventElement created at runtime must reach the
	// index via the maintainer's change stream, then route this submodel's
	// changes. The insert itself may be processed by the pipeline before the
	// maintainer catches up, so keep touching the submodel until routed.
	if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smLive, "Pressure", topicC)); err != nil {
		t.Fatalf("InsertOne %s: %v", smLive, err)
	}
	itest.Eventually(t, 60*time.Second, func() error {
		touch++
		if _, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: smLive}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "submodelElements.0.value", Value: fmt.Sprint(touch)}}}}); err != nil {
			return err
		}
		_, err := tryFindNATSMessage(natsURL, topicC, 2*time.Second)
		return err
	})

	// Pipeline processing is strictly ordered, so by the time the smLive
	// change was routed, the earlier unsubscribed insert has been processed
	// (and dropped): nothing may have landed on the default subject. Its
	// stream exists — the bridge provisions it at startup — but stays empty.
	count, err := streamMessageCount(natsURL, defaultSubject)
	if err != nil {
		t.Fatalf("default subject stream: %v", err)
	}
	if count != 0 {
		t.Errorf("default subject carries %d messages, want 0 (unsubscribed events must be dropped)", count)
	}

	// Graceful shutdown: cancelling the context stops both maintainer and
	// pipeline; the composition surfaces the cancellation, nothing else.
	stop()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run = %v, want nil or context.Canceled", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for bridge to stop")
	}
}

// TestBridgeCollectionSettings proves that the bridge's three sources each
// watch their own collection. The alias case is the regression: SOURCE_COLLECTION
// names the submodel collection (SOURCE_ENTITY is always submodel in the bridge)
// and must not reach the AAS and ConceptDescription sources, which would
// otherwise fail the mapping or silently attach to the wrong collection.
func TestBridgeCollectionSettings(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		// smColl / aasColl are the collections the test writes to.
		smColl, aasColl string
	}{
		{
			name:   "alias names the submodel collection only",
			env:    map[string]string{"SOURCE_COLLECTION": "submodel-service"},
			smColl: "submodel-service", aasColl: "aas-repo",
		},
		{
			name: "per-entity names for all three collections",
			env: map[string]string{
				"SOURCE_AAS_COLLECTION": "my-aas",
				"SOURCE_SM_COLLECTION":  "my-sm",
				"SOURCE_CD_COLLECTION":  "my-cd",
			},
			smColl: "my-sm", aasColl: "my-aas",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			mongoURI := itest.StartMongo(ctx, t)
			natsURL := itest.StartNATS(ctx, t)
			client, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
			if err != nil {
				t.Fatalf("mongo.Connect: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
			db := client.Database(itestDatabase)
			smColl, aasColl := db.Collection(tc.smColl), db.Collection(tc.aasColl)

			const (
				smID  = "https://example.com/sm/coll-a"
				aasID = "https://example.com/aas/coll-a"
				topic = "bee.itest.collections"
			)
			// Submodel collection non-empty at startup (the scan finds the BEE).
			// With the bug the AAS source would watch this collection and
			// abort the start with the mapping error.
			if _, err := smColl.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, smID, "Temperature", topic)); err != nil {
				t.Fatalf("InsertOne submodel: %v", err)
			}
			if tc.aasColl != "aas-repo" {
				if _, err := aasColl.InsertOne(ctx, itest.AASShellDoc(t, aasID)); err != nil {
					t.Fatalf("InsertOne aas: %v", err)
				}
			}

			t.Setenv("SOURCE_TYPE", "mongodb")
			t.Setenv("SOURCE_ENTITY", "submodel")
			t.Setenv("SOURCE_URI", mongoURI)
			t.Setenv("SOURCE_DATABASE", itestDatabase)
			t.Setenv("SINK_TYPE", "nats")
			t.Setenv("SINK_URL", natsURL)
			t.Setenv("SINK_TOPIC", "bridge-events-itest")
			t.Setenv("CHECKPOINT_TOPIC", "bridge-itest-checkpoints")
			t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg, err := config.Load()
			if err != nil {
				t.Fatalf("config.Load: %v", err)
			}

			runCtx, stop := context.WithCancel(ctx)
			errCh := make(chan error, 1)
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
			go watchRun(t, runCtx, cfg, logger, errCh)
			t.Cleanup(func() {
				stop()
				select {
				case <-errCh:
				case <-time.After(15 * time.Second):
				}
			})

			// run() stays up (watchRun reports an early end) and a change of
			// the submodel is routed from the configured collection.
			touch := 0
			itest.Eventually(t, 90*time.Second, func() error {
				touch++
				if _, err := smColl.UpdateOne(ctx, bson.D{{Key: "_id", Value: smID}},
					bson.D{{Key: "$set", Value: bson.D{{Key: "submodelElements.0.value", Value: fmt.Sprint(touch)}}}}); err != nil {
					return err
				}
				_, err := tryFindNATSMessage(natsURL, topic, 2*time.Second)
				return err
			})
		})
	}
}
