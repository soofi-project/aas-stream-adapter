//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// The sink-map tests run the bridge with SINKS_FILE and two real sinks, NATS
// (the default, which also holds the checkpoints) and Kafka, against BaSyx
// on PostgreSQL and on MongoDB. Each BasicEventElement has its own
// messageTopic, so where an event lands names the sink that took it.
//
// The BEEs live in a registration submodel and observe the properties of a
// separate data submodel. The maintainer re-derives a submodel's
// registrations from the change stream on every write to that submodel, so
// writes to the data submodel leave the scanned registrations in place, and
// only a write to the registration submodel replaces them.
//
//   - Phase 1 (scan path): a BEE whose messageBroker the map lists lands on
//     that sink only. A BEE without messageBroker, or with one no sink lists,
//     lands on the default sink; the unlisted one is warned about once.
//   - Phase 2 (scan to stream): a BEE added to the registration submodel
//     makes the change stream re-derive all its registrations. The broker
//     keys the stream derives must select the same sinks, or ToKafka falls
//     to the default.
//   - Phase 3 (failure): Kafka is paused. The first event for Kafka ends the
//     bridge with an error naming the sink, and a NATS-only event written
//     behind it is not delivered either (one failing sink halts all). After
//     Kafka resumes, a restart (which scans again) redelivers everything
//     from the checkpoint; duplicates are allowed, loss is not.
//
// Every Kafka topic is created before the run, including those that must
// stay empty: the readers only read partition 0, and they dial every topic's
// leader from phase 1 on, ToKafkaLive's included. The bridge creates a new
// routed topic itself (#266), which the Kafka sink's integration test
// TestPublisher_Integration_EnsureRoutedTopic covers.
const (
	sinkMapRegSM   = "urn:sinkmap:registrations"
	sinkMapDataSM  = "urn:sinkmap:data"
	sinkMapNATS    = "plant-nats"
	sinkMapKafka   = "plant-kafka"
	sinkMapWarnMsg = "messageBroker reference not mapped to a sink"
	// sinkMapUnknownDesc is the unlisted broker as the warning describes it
	// (aasref.DescribeReferenceKey).
	sinkMapUnknownDesc = "ExternalReference(GlobalReference=urn:sinkmap:broker:unknown)"

	natsDefaultSubject = "sinkmap.default"
	kafkaDefaultTopic  = "sinkmap-kafka-default"
)

// sinkMapKafkaRef is the messageBroker reference the sink file lists for
// Kafka.
func sinkMapKafkaRef() map[string]any {
	return map[string]any{"type": "ModelReference", "keys": []any{
		map[string]any{"type": "Submodel", "value": "https://sinkmap.example/sm/infra"},
		map[string]any{"type": "SubmodelElementCollection", "value": "Kafka"},
	}}
}

// sinkMapUnknownRef is a messageBroker reference no sink lists.
func sinkMapUnknownRef() map[string]any {
	return map[string]any{"type": "ExternalReference", "keys": []any{
		map[string]any{"type": "GlobalReference", "value": "urn:sinkmap:broker:unknown"},
	}}
}

// sinkMapBEE observes the top-level property prop of the data submodel on
// topic, with broker as
// its messageBroker (none when nil).
func sinkMapBEE(idShort, prop, topic string, broker map[string]any) map[string]any {
	bee := map[string]any{
		"modelType": "BasicEventElement",
		"idShort":   idShort,
		"observed": map[string]any{"type": "ModelReference", "keys": []any{
			map[string]any{"type": "Submodel", "value": sinkMapDataSM},
			map[string]any{"type": "Property", "value": prop},
		}},
		"direction":    "output",
		"state":        "on",
		"messageTopic": topic,
	}
	if broker != nil {
		bee["messageBroker"] = broker
	}
	return bee
}

// sinkMapTopic is one BEE's destination: the sink that must take it and the
// topic it names.
type sinkMapTopic struct {
	bee, topic string
	kafka      bool
}

var (
	toKafka     = sinkMapTopic{"ToKafka", "sm-to-kafka", true}
	bothKafka   = sinkMapTopic{"BothKafka", "sm-both-kafka", true}
	toKafkaLive = sinkMapTopic{"ToKafkaLive", "sm-to-kafka-live", true}
	bothNats    = sinkMapTopic{"BothNats", "sm.both.nats", false}
	toNats      = sinkMapTopic{"ToNats", "sm.to.nats", false}
	unmapped    = sinkMapTopic{"Unmapped", "sm.unmapped", false}
	probe       = sinkMapTopic{"Probe", "sm.probe", false}

	sinkMapTopics = []sinkMapTopic{toKafka, bothKafka, toKafkaLive, bothNats, toNats, unmapped, probe}
)

// createSinkMapSubmodels creates the data submodel and the registration
// submodel, which holds every BEE but ToKafkaLive (phase 2 adds it).
func createSinkMapSubmodels(t *testing.T, api *itest.BasyxGoAPI) {
	t.Helper()
	if err := api.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": sinkMapDataSM, "idShort": "SinkMapData",
		"submodelElements": []any{
			itest.GoProperty("P_K", "k0"),
			itest.GoProperty("P_K2", "l0"),
			itest.GoProperty("P_N", "n0"),
			itest.GoProperty("P_Both", "b0"),
			itest.GoProperty("P_U", "u0"),
			itest.GoProperty("P_X", "x0"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := api.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": sinkMapRegSM, "idShort": "SinkMapRegistrations",
		"submodelElements": []any{
			sinkMapBEE(toKafka.bee, "P_K", toKafka.topic, sinkMapKafkaRef()),
			sinkMapBEE(bothKafka.bee, "P_Both", bothKafka.topic, sinkMapKafkaRef()),
			sinkMapBEE(bothNats.bee, "P_Both", bothNats.topic, nil),
			sinkMapBEE(toNats.bee, "P_N", toNats.topic, nil),
			sinkMapBEE(unmapped.bee, "P_U", unmapped.topic, sinkMapUnknownRef()),
			sinkMapBEE(probe.bee, "P_X", probe.topic, nil),
		},
	}); err != nil {
		t.Fatal(err)
	}
}

// sinkMapConfig loads the bridge configuration the way a deployment does:
// config.Load with SINKS_FILE naming the sink map. env sets the source.
func sinkMapConfig(t *testing.T, env map[string]string, natsURL, kafkaBrokers string) *config.Config {
	t.Helper()
	sinks := fmt.Sprintf(`version: 1
default: %s
sinks:
  - name: %s
    type: nats
    url: %s
    topic: %s
  - name: %s
    type: kafka
    url: %s
    topic: %s
    references:
      - type: ModelReference
        keys:
          - {type: Submodel, value: "https://sinkmap.example/sm/infra"}
          - {type: SubmodelElementCollection, value: "Kafka"}
`, sinkMapNATS, sinkMapNATS, natsURL, natsDefaultSubject, sinkMapKafka, kafkaBrokers, kafkaDefaultTopic)
	path := filepath.Join(t.TempDir(), "sinks.yaml")
	if err := os.WriteFile(path, []byte(sinks), 0o600); err != nil {
		t.Fatal(err)
	}
	// Blank counts as unset, so an ambient value cannot leak in.
	for _, k := range []string{"SINK_TYPE", "SINK_URL", "SINK_TOPIC", "CHECKPOINT_TYPE", "EVENT_PERSPECTIVE"} {
		t.Setenv(k, "")
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	t.Setenv("SINKS_FILE", path)
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load with SINKS_FILE: %v", err)
	}
	if cfg.Sinks == nil || cfg.Sinks.Default != sinkMapNATS || cfg.Sink.Type != config.SinkNATS ||
		cfg.Sink.Topic != natsDefaultSubject || cfg.Checkpoint.Type != config.SinkNATS {
		t.Fatalf("config.Load: sinks %+v, sink %+v, checkpoint %+v; want the NATS default sink and NATS checkpoints",
			cfg.Sinks, cfg.Sink, cfg.Checkpoint)
	}
	for _, w := range cfg.Warnings {
		t.Logf("config warning: %s", w)
	}
	return cfg
}

// TestBridgePostgresSinkMap runs the scenario against BaSyx Go on PostgreSQL.
func TestBridgePostgresSinkMap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	createSinkMapSubmodels(t, st.API)
	pool, err := pgxpool.New(ctx, st.Primary.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	natsURL := itest.StartNATS(ctx, t)
	brokers, pause, unpause := itest.StartKafkaPausable(ctx, t)

	cfg := sinkMapConfig(t, map[string]string{
		"SOURCE_TYPE":        string(config.SourcePostgreSQL),
		"SOURCE_ENTITY":      string(config.EntitySubmodel),
		"SOURCE_URI":         st.Primary.QueryURI,
		"SOURCE_REPLICA_URI": st.ReplicaURI,
		"CHECKPOINT_TOPIC":   "sinkmap-pg-checkpoints",
	}, natsURL, brokers)
	runSinkMapScenario(ctx, t, st.API, natsURL, brokers, pause, unpause, cfg,
		func() { awaitSlotExists(ctx, t, pool, bridgeSlot, 120*time.Second) })
}

// TestBridgeMongoSinkMap runs the scenario against BaSyx Java on MongoDB.
func TestBridgeMongoSinkMap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	nw := itest.StartNetwork(ctx, t)
	mongoURI := itest.StartMongoNetworked(ctx, t, nw)
	api := itest.NewBasyxGoAPI(itest.StartBasyxEnvironment(ctx, t, nw))
	createSinkMapSubmodels(t, api)
	natsURL := itest.StartNATS(ctx, t)
	brokers, pause, unpause := itest.StartKafkaPausable(ctx, t)

	cfg := sinkMapConfig(t, map[string]string{
		"SOURCE_TYPE":      string(config.SourceMongoDB),
		"SOURCE_ENTITY":    string(config.EntitySubmodel),
		"SOURCE_URI":       mongoURI,
		"SOURCE_DATABASE":  itest.BasyxDatabase,
		"CHECKPOINT_TOPIC": "sinkmap-mongo-checkpoints",
	}, natsURL, brokers)
	runSinkMapScenario(ctx, t, api, natsURL, brokers, pause, unpause, cfg, func() {})
}

// runSinkMapScenario is the shared body. afterStart blocks until the source
// captures every later write (the PostgreSQL slot); both backends then write
// the probe until its event arrives.
func runSinkMapScenario(ctx context.Context, t *testing.T, api *itest.BasyxGoAPI, natsURL, brokers string,
	pause, unpause func(), cfg *config.Config, afterStart func()) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	set := func(prop, value string) { t.Helper(); must(api.PatchValue(sinkMapDataSM, prop, value)) }
	r := &sinkMapReader{t: t, natsURL: natsURL, brokers: brokers, set: set}

	for _, tp := range sinkMapTopics {
		itest.CreateTopic(t, brokers, tp.topic, 1)
	}
	itest.CreateTopic(t, brokers, kafkaDefaultTopic, 1)

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	logs := &logCapture{}
	logger := slog.New(&captureHandler{
		inner: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}),
		store: logs,
	})

	// Phase 1: selection, registrations from the startup scan.
	stop, errCh := startBridgeFallible(ctx, t, cfg, logger)
	afterStart()
	warmUp(t, natsURL, probe.topic, sinkMapRegSM+"/"+probe.bee, event.LoadChangeTypeSemantics(), func(i int) error {
		return api.PatchValue(sinkMapDataSM, "P_X", fmt.Sprintf("p%d", i))
	})
	set("P_K", "k1")
	set("P_N", "n1")
	set("P_Both", "b1")
	set("P_U", "u1")
	set("P_U", "u2")
	r.sentinel(errCh, "x1", "k-sentinel1")

	r.requireValues(toKafka, "k1")
	r.requireValues(bothKafka, "b1")
	r.requireValues(bothNats, "b1")
	r.requireValues(toNats, "n1")
	r.requireValues(unmapped, "u1", "u2")
	r.checkIsolation("phase 1")
	if n := logs.count(sinkMapWarnMsg, "message_broker", sinkMapUnknownDesc); n != 1 {
		t.Errorf("warnings for the unlisted broker = %d, want 1 (two events, warned once)", n)
	}
	// submodel_id names the changed submodel, here the data submodel.
	if n := logs.count(sinkMapWarnMsg, "submodel_id", sinkMapDataSM); n != 1 {
		t.Errorf("unmapped-broker warnings for the submodel = %d, want 1 (none for a BEE without messageBroker)", n)
	}

	// Phase 2: a BEE added to the registration submodel makes the change
	// stream re-derive every registration of that submodel, ToKafka's
	// included.
	must(api.CreateElement(sinkMapRegSM, "", sinkMapBEE(toKafkaLive.bee, "P_K2", toKafkaLive.topic, sinkMapKafkaRef())))
	i := 0
	r.await(errCh, 120*time.Second, "the first ToKafkaLive event on Kafka", func() bool {
		i++
		set("P_K2", fmt.Sprintf("l%d", i))
		return len(r.read(toKafkaLive)) > 0
	})
	set("P_K", "k2")
	r.await(errCh, 60*time.Second, "k2 on Kafka "+toKafka.topic, func() bool {
		return r.count(toKafka, "k2") > 0
	})
	r.checkIsolation("phase 2")
	// The router warns once per unlisted broker for its lifetime, so the
	// re-derived registration of Unmapped does not warn again.
	set("P_U", "u3")
	r.sentinel(errCh, "x-phase2", "k-sentinel-phase2")
	r.requireValues(unmapped, "u3")
	if n := logs.count(sinkMapWarnMsg, "message_broker", sinkMapUnknownDesc); n != 1 {
		t.Errorf("warnings for the unlisted broker after re-derivation = %d, want still 1", n)
	}

	// Phase 3: Kafka fails. b2 goes to both sinks; k3 (Kafka only) and n2
	// (NATS only) are written right behind it, while the bridge still runs.
	pause()
	failAt := time.Now()
	set("P_Both", "b2")
	set("P_K", "k3")
	set("P_N", "n2")
	// The publish gives up after the pipeline's 30 s timeout. run then waits
	// in kafka-go's Writer.Close for the batch's own background retries
	// (10 attempts of up to 10 s each plus backoff), measured at 62 s and
	// bounded near 110 s. 150 s leaves room above that bound.
	err := awaitBridgeFailure(t, errCh, 150*time.Second)
	t.Logf("bridge ended %s after Kafka paused: %v", time.Since(failAt).Round(time.Second), err)
	if !strings.Contains(err.Error(), "sink "+sinkMapKafka) {
		t.Errorf("run = %v, want an error naming sink %s", err, sinkMapKafka)
	}
	// The healthy sink got nothing behind the failing event: one failing
	// sink halts the pipeline for all.
	if n := r.count(toNats, "n2"); n != 0 {
		t.Errorf("n2 reached NATS while the pipeline was halted on Kafka (%d times)", n)
	}
	// Kafka is still paused, so only NATS can be read: b2 is there when
	// BothNats was published before BothKafka failed.
	t.Logf("before restart: b2 on NATS %d time(s)", r.count(bothNats, "b2"))

	unpause()
	// A resumed broker answers "Not Leader For Partition" for a moment; the
	// strict reads below must not meet that.
	for _, tp := range sinkMapTopics {
		if tp.kafka {
			itest.AwaitKafkaLeader(t, brokers, tp.topic, 60*time.Second)
		}
	}
	itest.AwaitKafkaLeader(t, brokers, kafkaDefaultTopic, 60*time.Second)
	stop, errCh = startBridgeFallible(ctx, t, cfg, logger)
	r.await(errCh, 120*time.Second, "b2, k3 and n2 redelivered on their sinks", func() bool {
		return r.count(bothKafka, "b2") > 0 && r.count(toKafka, "k3") > 0 &&
			r.count(bothNats, "b2") > 0 && r.count(toNats, "n2") > 0
	})
	t.Logf("after restart: b2 on NATS %d time(s), on Kafka %d time(s); k3 on Kafka %d time(s); n2 on NATS %d time(s)",
		r.count(bothNats, "b2"), r.count(bothKafka, "b2"), r.count(toKafka, "k3"), r.count(toNats, "n2"))
	r.sentinel(errCh, "x2", "k-sentinel2")
	r.checkIsolation("phase 3")
	awaitBridgeStop(t, stop, errCh)
}

// sinkMapReader reads both sinks. set writes a property of the submodel.
type sinkMapReader struct {
	t                *testing.T
	natsURL, brokers string
	set              func(prop, value string)
}

// read returns every message on tp's topic, on tp's sink. Both reads fail
// the test on any error, so an empty result means the topic is empty.
func (r *sinkMapReader) read(tp sinkMapTopic) []modeMsg {
	r.t.Helper()
	var raws [][]byte
	if tp.kafka {
		for _, m := range itest.ReadKafkaTopic(r.t, r.brokers, tp.topic, 30*time.Second) {
			raws = append(raws, m.Value)
		}
	} else {
		raws = r.readNATS(tp.topic)
	}
	ms := make([]modeMsg, 0, len(raws))
	for _, raw := range raws {
		ms = append(ms, decodeModeMsg(r.t, raw))
	}
	return ms
}

// count returns how often value arrived on tp's topic.
func (r *sinkMapReader) count(tp sinkMapTopic, value string) int {
	r.t.Helper()
	n := 0
	for _, m := range r.read(tp) {
		if m.value == value {
			n++
		}
	}
	return n
}

// requireValues fails unless every value arrived on tp's topic.
func (r *sinkMapReader) requireValues(tp sinkMapTopic, values ...string) {
	r.t.Helper()
	ms := r.read(tp)
	for _, v := range values {
		found := false
		for _, m := range ms {
			found = found || m.value == v
		}
		if !found {
			r.t.Errorf("%s (%s): %q missing, have %+v", tp.topic, tp.bee, v, ms)
		}
	}
}

// await polls cond until it holds, failing the test after timeout, as soon
// as the bridge returns, or as soon as a Kafka BEE's topic shows up on NATS
// (its broker key no longer selects Kafka).
func (r *sinkMapReader) await(errCh <-chan error, timeout time.Duration, what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		requireRunning(r.t, errCh)
		for _, tp := range sinkMapTopics {
			if tp.kafka && r.natsStreamExists(tp.topic) {
				r.t.Fatalf("waiting for %s: %s reached NATS, its broker key no longer selects Kafka", what, tp.bee)
			}
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// sentinel writes the probe property, then ToKafka's, and waits for both.
// The submodel pipeline publishes in source order, so once they arrived
// every earlier write has been published.
func (r *sinkMapReader) sentinel(errCh <-chan error, probeValue, kafkaValue string) {
	r.t.Helper()
	r.set("P_X", probeValue)
	r.set("P_K", kafkaValue)
	r.await(errCh, 120*time.Second, "sentinels "+probeValue+" and "+kafkaValue, func() bool {
		return r.count(probe, probeValue) > 0 && r.count(toKafka, kafkaValue) > 0
	})
}

// readNATS returns every message on subject. A subject without a stream
// has never been published to and reads as empty. Any other error fails
// the test, and so does a message count short of what the consumer
// reported pending when it was created.
func (r *sinkMapReader) readNATS(subject string) [][]byte {
	r.t.Helper()
	nc, err := natsclient.Connect(r.natsURL)
	if err != nil {
		r.t.Fatalf("nats connect: %v", err)
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		r.t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := js.StreamNameBySubject(ctx, subject)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		r.t.Fatalf("stream for subject %q: %v", subject, err)
	}
	cons, err := js.CreateConsumer(ctx, stream, jetstream.ConsumerConfig{
		FilterSubject:     subject,
		DeliverPolicy:     jetstream.DeliverAllPolicy,
		AckPolicy:         jetstream.AckNonePolicy,
		InactiveThreshold: time.Minute,
	})
	if err != nil {
		r.t.Fatalf("consumer on %q: %v", subject, err)
	}
	pending := int(cons.CachedInfo().NumPending)
	raws := make([][]byte, 0, pending)
	for len(raws) < pending {
		msg, err := cons.Next(jetstream.FetchMaxWait(10 * time.Second))
		if err != nil {
			r.t.Fatalf("read %q: %d of %d messages: %v", subject, len(raws), pending, err)
		}
		raws = append(raws, msg.Data())
	}
	return raws
}

// natsStreamExists reports whether a NATS stream covers subject. Any error
// but "no such stream" fails the test, so a broken connection cannot pass
// as absence.
func (r *sinkMapReader) natsStreamExists(subject string) bool {
	r.t.Helper()
	nc, err := natsclient.Connect(r.natsURL)
	if err != nil {
		r.t.Fatalf("nats connect: %v", err)
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		r.t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = js.StreamNameBySubject(ctx, subject)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return false
	}
	if err != nil {
		r.t.Fatalf("stream for subject %q: %v", subject, err)
	}
	return true
}

// checkIsolation checks that every event so far landed only where its BEE's
// broker sends it: each BEE topic carries only that BEE's events on its own
// sink, no BEE topic exists on the other sink, and neither default topic
// carries anything.
func (r *sinkMapReader) checkIsolation(phase string) {
	r.t.Helper()
	for _, tp := range sinkMapTopics {
		for _, m := range r.read(tp) {
			if m.source != sinkMapRegSM+"/"+tp.bee {
				r.t.Errorf("%s: %s carries an event from %s (value %q), want only %s", phase, tp.topic, m.source, m.value, tp.bee)
			}
		}
		if tp.kafka {
			if r.natsStreamExists(tp.topic) {
				r.t.Errorf("%s: NATS has a stream for %s, a Kafka BEE's topic", phase, tp.topic)
			}
		} else if ms := r.read(sinkMapTopic{tp.bee, tp.topic, true}); len(ms) > 0 {
			r.t.Errorf("%s: Kafka topic %s carries %+v, a NATS BEE's topic", phase, tp.topic, ms)
		}
	}
	if n, err := streamMessageCount(r.natsURL, natsDefaultSubject); err != nil || n != 0 {
		r.t.Errorf("%s: NATS default subject: %d messages (err %v), want 0", phase, n, err)
	}
	if ms := r.read(sinkMapTopic{"", kafkaDefaultTopic, true}); len(ms) > 0 {
		r.t.Errorf("%s: Kafka default topic carries %+v, want nothing", phase, ms)
	}
}
