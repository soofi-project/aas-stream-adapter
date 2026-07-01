package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// newSource must reject backends that are configured but not yet wired into the
// composition root, with a clear "not yet implemented" message rather than a
// nil panic downstream.
func TestNewSourceUnimplementedBackends(t *testing.T) {
	for _, typ := range []config.SourceType{config.SourceCouchDB, config.SourcePostgreSQL} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := newSource(context.Background(), config.SourceConfig{
				Type:   typ,
				Entity: config.EntityAAS,
				URI:    "irrelevant",
			}, slog.Default())
			if err == nil {
				t.Fatalf("expected error for unimplemented backend %q", typ)
			}
			if !strings.Contains(err.Error(), "not yet implemented") {
				t.Errorf("error %q should mention 'not yet implemented'", err)
			}
		})
	}
}

// newSource for MongoDB must select the adapter matching the configured entity.
// A URI without a database makes every entity adapter's constructor fail in
// ResolveDatabaseName before any network I/O, and the error is prefixed with
// the adapter's package name — which proves the correct adapter was picked.
func TestNewSourceMongoDispatchesPerEntity(t *testing.T) {
	cases := map[config.SourceEntity]string{
		config.EntityAAS:                "mongo/aas",
		config.EntitySubmodel:           "mongo/submodel",
		config.EntityConceptDescription: "mongo/conceptdescription",
	}
	for entity, wantPrefix := range cases {
		t.Run(string(entity), func(t *testing.T) {
			_, err := newSource(context.Background(), config.SourceConfig{
				Type:   config.SourceMongoDB,
				Entity: entity,
				URI:    "mongodb://localhost:27017", // no database in path
			}, slog.Default())
			if err == nil {
				t.Fatalf("expected error for database-less URI")
			}
			if !strings.Contains(err.Error(), wantPrefix) {
				t.Errorf("error %q should originate from the %q adapter", err, wantPrefix)
			}
		})
	}
}

// All publisher and checkpoint-store backends (Kafka, NATS, MQTT) are now wired.

// The NATS sink is wired: newPublisher must attempt a real connection rather
// than returning a "not yet implemented" error. The connection will fail when
// no NATS server is available, but the error must not be the placeholder.
func TestNewPublisherNATSIsWired(t *testing.T) {
	_, err := newPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkNATS,
		URL:   "nats://localhost:4222",
		Topic: "aas-events",
	}, config.EncodingJSON, slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("NATS publisher should be wired, got: %v", err)
	}
	// A connection error (server not running) is expected in a unit-test
	// environment — that is fine; "not yet implemented" is not.
}

// The Kafka sink is now wired: newPublisher must construct a real publisher
// (kafka-go connects lazily, so this does no network I/O) rather than the
// not-implemented error path.
func TestNewPublisherKafka(t *testing.T) {
	pub, err := newPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkKafka,
		URL:   "localhost:9092",
		Topic: "aas-events",
	}, config.EncodingJSON, slog.Default())
	if err != nil {
		t.Fatalf("newPublisher(kafka): %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "kafka") {
		t.Errorf("Name() = %q, want a kafka publisher", pub.Name())
	}
}

// The MQTT sink is wired (#21): newPublisher must attempt a real connection
// rather than returning "not yet implemented". Paho connects eagerly, so with
// no broker running this yields a connect error — that is expected; the
// "not yet implemented" placeholder must be gone. SINK_MQTT_QOS is read by
// the sink (LoadQoS), not threaded through newPublisher.
func TestNewPublisherMQTTIsWired(t *testing.T) {
	t.Setenv("SINK_MQTT_QOS", "1")
	_, err := newPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkMQTT,
		URL:   "tcp://localhost:1883",
		Topic: "aas/events",
	}, config.EncodingJSON, slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("MQTT publisher should be wired, got: %v", err)
	}
}

// The HTTP sink is wired: newPublisher must construct a real publisher
// (net/http connects lazily, so this does no network I/O) rather than the
// not-implemented error path. SINK_HTTP_TIMEOUT / SINK_HTTP_MAX_ATTEMPTS are
// read by the sink itself, not threaded through newPublisher.
func TestNewPublisherHTTP(t *testing.T) {
	pub, err := newPublisher(context.Background(), config.SinkConfig{
		Type: config.SinkHTTP,
		URL:  "http://localhost:8080/events",
	}, config.EncodingJSON, slog.Default())
	if err != nil {
		t.Fatalf("newPublisher(http): %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "http") {
		t.Errorf("Name() = %q, want an http publisher", pub.Name())
	}
}

// The MQTT checkpoint store is now wired: newCheckpointStore must attempt a real
// connection rather than returning "not yet implemented". Paho connects eagerly,
// so with no broker running this yields a connect error — that is expected; the
// "not yet implemented" placeholder must be gone.
func TestNewCheckpointStoreMQTTIsWired(t *testing.T) {
	_, err := newCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkMQTT},
		config.SinkConfig{Type: config.SinkMQTT, URL: "tcp://localhost:1883"},
		"mongodb-aas", slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("MQTT checkpoint store should be wired, got: %v", err)
	}
}

// The NATS checkpoint store is now wired: newCheckpointStore must attempt a real
// connection rather than returning "not yet implemented". The connection will
// fail when no NATS server is available, but the error must not be the placeholder.
func TestNewCheckpointStoreNATSIsWired(t *testing.T) {
	_, err := newCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkNATS},
		config.SinkConfig{Type: config.SinkNATS, URL: "nats://localhost:4222"},
		"mongodb-aas", slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("NATS checkpoint store should be wired, got: %v", err)
	}
	// A connection error (server not running) is expected in a unit-test
	// environment — that is fine; "not yet implemented" is not.
}

// The Kafka checkpoint store is now wired: newCheckpointStore must construct a
// real store (kafka-go connects lazily, so this does no network I/O) that
// implements the provisioning hook run() calls best-effort at startup.
func TestNewCheckpointStoreKafka(t *testing.T) {
	store, err := newCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkKafka},
		config.SinkConfig{Type: config.SinkKafka, URL: "localhost:9092"},
		"mongodb-aas", slog.Default())
	if err != nil {
		t.Fatalf("newCheckpointStore(kafka): %v", err)
	}
	defer store.Close()
	if _, ok := store.(interface{ EnsureTopic(context.Context) error }); !ok {
		t.Errorf("kafka checkpoint store should implement EnsureTopic for provisioning")
	}
}

// run must surface a failure to build the source as an error (not a panic) so
// the process exits non-zero and Kubernetes restarts it.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourceCouchDB, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}
