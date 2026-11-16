//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
)

const (
	itestDatabase   = "aas-itest"
	itestCollection = "aas-repo"
)

// errNoCheckpoint signals an Eventually loop that no checkpoint has been stored
// yet, so it should keep polling.
var errNoCheckpoint = errors.New("no checkpoint stored yet")

// closableSource is a SourceAdapter whose resources can be released. All
// concrete Mongo source adapters (*aas.Adapter, *submodel.Adapter,
// *conceptdescription.Adapter) satisfy it, so the shared pipeline harness can
// host any of them without depending on a concrete type.
type closableSource interface {
	mirror.SourceAdapter
	Close() error
}

// pipeline bundles the three production components plus the goroutine running
// mirror.Run, so a test can start the real MongoDB→Kafka path and later
// simulate a crash by cancelling its context.
type pipeline struct {
	source closableSource
	pub    *kafka.Publisher
	store  *kafka.CheckpointStore
	cancel context.CancelFunc
	errCh  chan error
}

// startPipeline builds the AAS source against the given Mongo and runs the
// real MongoDB→Kafka path. It is the controlled-insert harness; the BaSyx
// contract test uses startPipelineWithSource with the other entity
// sources. The pipeline is stopped (and its components closed) via t.Cleanup
// unless the test stops it earlier with stop().
func startPipeline(ctx context.Context, t *testing.T, mongoURI, brokers, eventTopic, cpTopic string) *pipeline {
	t.Helper()

	source, err := aas.New(ctx, aas.Config{
		URI:            mongoURI,
		DatabaseName:   itestDatabase,
		CollectionName: itestCollection,
	})
	if err != nil {
		t.Fatalf("aas.New: %v", err)
	}
	return startPipelineWithSource(ctx, t, source, brokers, eventTopic, cpTopic)
}

// startPipelineWithSource wires the real Kafka publisher and checkpoint store
// exactly as the composition root does, provisions the checkpoint topic, and
// runs mirror.Run against the supplied source in a goroutine. The pipeline is
// stopped (and its components closed) via t.Cleanup unless the test stops it
// earlier with stop().
func startPipelineWithSource(ctx context.Context, t *testing.T, source closableSource, brokers, eventTopic, cpTopic string) *pipeline {
	t.Helper()

	pub, err := kafka.New(kafka.Config{URL: brokers, Topic: eventTopic})
	if err != nil {
		t.Fatalf("kafka.New: %v", err)
	}
	store, err := kafka.NewCheckpointStore(kafka.CheckpointConfig{URL: brokers, Topic: cpTopic, Source: source.Name()})
	if err != nil {
		t.Fatalf("kafka.NewCheckpointStore: %v", err)
	}
	if err := store.EnsureTopic(ctx); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	p := &pipeline{source: source, pub: pub, store: store, cancel: cancel, errCh: make(chan error, 1)}
	go func() { p.errCh <- mirror.Run(runCtx, source, mirror.PassthroughRouter{}, pub, store, nil) }()

	t.Cleanup(p.stop)
	return p
}

// stop cancels the pipeline context, waits for mirror.Run to return, and closes
// the components. It is safe to call more than once (cancel is idempotent and
// the goroutine result is drained at most once).
func (p *pipeline) stop() {
	p.cancel()
	select {
	case <-p.errCh:
	case <-time.After(15 * time.Second):
	}
	p.pub.Close()
	p.store.Close()
	p.source.Close()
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

// awaitStreamLive repeatedly inserts a throwaway warmup shell until its event
// shows up on the topic, proving the change stream is open. The source
// live-tails (no backfill), so an insert before the stream opens is missed;
// this replaces a fixed sleep with a retry on documents whose distinct keys
// keep them out of the per-entity assertions.
//
// Every attempt MUST write a *different* document. MongoDB writes no oplog
// entry — and therefore emits no change event — for a write whose result
// document is byte-identical to what is already stored, so re-upserting one
// fixed warmup document makes every iteration after the first a silent no-op:
// if the stream was not yet live when the first one landed, no event is ever
// produced again and the loop burns its full timeout. Hence a fresh id per
// attempt and InsertOne, which can never be a no-op.
func awaitStreamLive(ctx context.Context, t *testing.T, p *pipeline, coll *mongo.Collection, brokers, eventTopic string) {
	t.Helper()

	attempt := 0
	itest.Eventually(t, 90*time.Second, func() error {
		// A dead pipeline would otherwise cost the full timeout and report only
		// "condition not met"; fail immediately with mirror.Run's own result
		// instead. Any result means the pipeline is gone — a clean return is
		// just as fatal here as an error, since nothing is left to produce the
		// event this loop waits for. The value goes back into the buffered
		// channel first (deferred, so it happens even on t.Fatalf's Goexit),
		// keeping stop() off its 15 s timeout during cleanup.
		select {
		case err := <-p.errCh:
			defer func() { p.errCh <- err }()
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("pipeline died while waiting for the change stream: %v", err)
			}
			t.Fatalf("pipeline stopped before the change stream went live: mirror.Run returned %v", err)
		default:
		}

		attempt++
		warmupID := fmt.Sprintf("https://example.com/aas/warmup-%d", attempt)
		if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, warmupID)); err != nil {
			return err
		}
		_, err := itest.TryReadOneKafkaMessage(brokers, eventTopic, time.Second)
		return err
	})
}

// awaitReadyMarker replaces the warm-up loop: it registers the readiness marker
// exactly as run does and waits for the file. The source writes it only once the
// change stream is open, so a write made after this returns is observed without
// a single retry.
func awaitReadyMarker(t *testing.T, p *pipeline) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ready")
	registerReady(p.source, path, slog.Default())
	itest.Eventually(t, 90*time.Second, func() error {
		select {
		case err := <-p.errCh:
			defer func() { p.errCh <- err }()
			t.Fatalf("pipeline stopped before the source became ready: %v", err)
		default:
		}
		if !ready.Exists(path) {
			return errors.New("readiness marker not written yet")
		}
		return nil
	})
}

// TestPipelineDeliversWriteRightAfterReadyMarker proves the readiness contract:
// a write committed immediately after the marker appears is delivered, with no
// warm-up writes before it. On a first start the change stream tails from "now",
// so any write made before the stream is open would be lost.
func TestPipelineDeliversWriteRightAfterReadyMarker(t *testing.T) {
	ctx := context.Background()
	mongoURI := itest.StartMongo(ctx, t)
	brokers := itest.StartKafka(ctx, t)

	const (
		eventTopic = "aas-events-ready"
		cpTopic    = "aas-checkpoints-ready"
		shellID    = "https://example.com/aas/shell-ready-1"
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)
	coll := connectColl(ctx, t, mongoURI)

	p := startPipeline(ctx, t, mongoURI, brokers, eventTopic, cpTopic)
	awaitReadyMarker(t, p)

	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, shellID)); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	itest.FindKafkaMessageByKey(t, brokers, eventTopic, shellID, 30*time.Second)
}

// TestPipelineDeliversInsert proves the full MongoDB→Kafka path: an inserted AAS
// shell is decoded, mapped to the IDTA payload, published keyed by its id, and a
// checkpoint is durably stored.
func TestPipelineDeliversInsert(t *testing.T) {
	ctx := context.Background()
	mongoURI := itest.StartMongo(ctx, t)
	brokers := itest.StartKafka(ctx, t)

	const (
		eventTopic = "aas-events-deliver"
		cpTopic    = "aas-checkpoints-deliver"
		shellID    = "https://example.com/aas/shell-deliver-1"
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)
	coll := connectColl(ctx, t, mongoURI)

	p := startPipeline(ctx, t, mongoURI, brokers, eventTopic, cpTopic)
	awaitReadyMarker(t, p)

	// Insert the representative shell; the stream is now live so its insert
	// event is captured.
	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, shellID)); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	msg := itest.FindKafkaMessageByKey(t, brokers, eventTopic, shellID, 30*time.Second)

	var payload event.IDTAEventPayload
	if err := json.Unmarshal(msg.Value, &payload); err != nil {
		t.Fatalf("decode published IDTA payload: %v", err)
	}
	if got := event.ObservableReferenceID(payload.ObservableReference); got != shellID {
		t.Errorf("ObservableReference = %s, want %s", got, shellID)
	}
	if payload.ChangeType == "" {
		t.Error("ChangeType is empty, want the change-type IRI")
	}

	// The serialized shell must round-trip: the SDK-emitted payload carries the
	// AAS "id" and must NOT carry MongoDB/Spring metadata (proves the decode
	// path stripped "_id"/"_class").
	shell, ok := payload.Payload.(map[string]any)
	if !ok {
		t.Fatalf("embedded shell payload is %T, want map[string]any", payload.Payload)
	}
	if shell["id"] != shellID {
		t.Errorf("payload shell id = %v, want %q", shell["id"], shellID)
	}
	if _, ok := shell["_id"]; ok {
		t.Error("published payload leaked MongoDB _id")
	}
	if _, ok := shell["_class"]; ok {
		t.Error("published payload leaked Spring _class")
	}

	// A checkpoint must land in the checkpoint topic.
	itest.Eventually(t, 15*time.Second, func() error {
		cp, err := p.store.Load(ctx)
		if err != nil {
			return err
		}
		if cp == nil {
			return errNoCheckpoint
		}
		return nil
	})
}

// TestPipelineResumesAfterRestart proves crash/resume: events delivered before a
// simulated crash are checkpointed, an event inserted while the adapter is down
// is delivered after restart (the resume token round-tripped through the real
// Kafka checkpoint topic), and the earlier events are not mass-replayed.
func TestPipelineResumesAfterRestart(t *testing.T) {
	ctx := context.Background()
	mongoURI := itest.StartMongo(ctx, t)
	brokers := itest.StartKafka(ctx, t)

	const (
		eventTopic = "aas-events-resume"
		cpTopic    = "aas-checkpoints-resume"
		ev1ID      = "https://example.com/aas/resume-ev1"
		ev2ID      = "https://example.com/aas/resume-ev2"
		ev3ID      = "https://example.com/aas/resume-ev3"
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)
	coll := connectColl(ctx, t, mongoURI)

	// First run: deliver EV1 and EV2, then ensure their position is checkpointed.
	p1 := startPipeline(ctx, t, mongoURI, brokers, eventTopic, cpTopic)
	awaitStreamLive(ctx, t, p1, coll, brokers, eventTopic)

	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, ev1ID)); err != nil {
		t.Fatalf("insert EV1: %v", err)
	}
	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, ev2ID)); err != nil {
		t.Fatalf("insert EV2: %v", err)
	}
	// Wait until EV2 is delivered (so EV1 is too, in order)...
	itest.FindKafkaMessageByKey(t, brokers, eventTopic, ev2ID, 30*time.Second)
	// ...and until a checkpoint has been durably stored (at least past EV1).
	itest.Eventually(t, 15*time.Second, func() error {
		cp, err := p1.store.Load(ctx)
		if err != nil {
			return err
		}
		if cp == nil {
			return errNoCheckpoint
		}
		return nil
	})

	// Simulated crash: stop the pipeline entirely.
	p1.stop()

	// EV3 is inserted while the adapter is down. It survives in the oplog and
	// must be delivered after restart via ResumeAfter(token).
	if _, err := coll.InsertOne(ctx, itest.AASShellDoc(t, ev3ID)); err != nil {
		t.Fatalf("insert EV3 while stopped: %v", err)
	}

	// Restart: a brand-new source + store seeded from the persisted checkpoint.
	startPipeline(ctx, t, mongoURI, brokers, eventTopic, cpTopic)

	// EV3 (inserted while down) is delivered after the restart.
	itest.FindKafkaMessageByKey(t, brokers, eventTopic, ev3ID, 30*time.Second)

	// The earlier log was not mass-replayed: EV1 (checkpointed well before the
	// crash) appears exactly once; EV2 at most twice (it may replay once if the
	// crash landed between its publish and its checkpoint). Had the resume token
	// not round-tripped, the restart would have re-delivered EV1 from scratch.
	msgs := itest.DrainKafkaMessages(t, brokers, eventTopic, 3*time.Second)
	counts := map[string]int{}
	for _, m := range msgs {
		counts[string(m.Key)]++
	}
	if counts[ev1ID] != 1 {
		t.Errorf("EV1 delivered %d times, want exactly 1 (no mass replay)", counts[ev1ID])
	}
	if counts[ev2ID] < 1 || counts[ev2ID] > 2 {
		t.Errorf("EV2 delivered %d times, want 1 or 2", counts[ev2ID])
	}
	if counts[ev3ID] < 1 {
		t.Errorf("EV3 delivered %d times, want at least 1", counts[ev3ID])
	}
}
