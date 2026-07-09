package wiring

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// NewSource for PostgreSQL must select the adapter matching the configured entity.
func TestNewSourcePostgresIsWired(t *testing.T) {
	cases := []config.SourceEntity{config.EntityAAS, config.EntitySubmodel}
	for _, entity := range cases {
		t.Run(string(entity), func(t *testing.T) {
			_, err := NewSource(context.Background(), config.SourceConfig{
				Type:   config.SourcePostgreSQL,
				Entity: entity,
				URI:    "postgres://localhost:5432/aas?sslmode=disable",
			}, slog.Default())
			if err == nil {
				t.Fatal("expected connection error for unreachable database")
			}
			if strings.Contains(err.Error(), "not yet implemented") {
				t.Errorf("postgres source for %q should be wired, got: %v", entity, err)
			}
		})
	}
}

// NewSource for MongoDB must select the adapter matching the configured entity.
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
			_, err := NewSource(context.Background(), config.SourceConfig{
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

// All publisher and checkpoint-store backends (Kafka, NATS, MQTT) are wired.

// The NATS sink is wired: NewPublisher must attempt a real connection rather
// than returning a "not yet implemented" error. The connection will fail when
// no NATS server is available, but the error must not be the placeholder.
func TestNewPublisherNATSIsWired(t *testing.T) {
	_, err := NewPublisher(context.Background(), config.SinkConfig{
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

// The Kafka sink is wired: NewPublisher must construct a real publisher
// (kafka-go connects lazily, so this does no network I/O) rather than the
// not-implemented error path.
func TestNewPublisherKafka(t *testing.T) {
	pub, err := NewPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkKafka,
		URL:   "localhost:9092",
		Topic: "aas-events",
	}, config.EncodingJSON, slog.Default())
	if err != nil {
		t.Fatalf("NewPublisher(kafka): %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "kafka") {
		t.Errorf("Name() = %q, want a kafka publisher", pub.Name())
	}
}

// The MQTT sink is wired (#21): NewPublisher must attempt a real connection
// rather than returning "not yet implemented". Paho connects eagerly, so with
// no broker running this yields a connect error — that is expected; the
// "not yet implemented" placeholder must be gone. SINK_MQTT_QOS is read by
// the sink (LoadQoS), not threaded through NewPublisher.
func TestNewPublisherMQTTIsWired(t *testing.T) {
	t.Setenv("SINK_MQTT_QOS", "1")
	_, err := NewPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkMQTT,
		URL:   "tcp://localhost:1883",
		Topic: "aas/events",
	}, config.EncodingJSON, slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("MQTT publisher should be wired, got: %v", err)
	}
}

// The HTTP sink is wired: NewPublisher must construct a real publisher
// (net/http connects lazily, so this does no network I/O) rather than the
// not-implemented error path. SINK_HTTP_TIMEOUT / SINK_HTTP_MAX_ATTEMPTS are
// read by the sink itself, not threaded through NewPublisher.
func TestNewPublisherHTTP(t *testing.T) {
	pub, err := NewPublisher(context.Background(), config.SinkConfig{
		Type: config.SinkHTTP,
		URL:  "http://localhost:8080/events",
	}, config.EncodingJSON, slog.Default())
	if err != nil {
		t.Fatalf("NewPublisher(http): %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "http") {
		t.Errorf("Name() = %q, want an http publisher", pub.Name())
	}
}

// The MQTT checkpoint store is wired: NewCheckpointStore must attempt a real
// connection rather than returning "not yet implemented". Paho connects eagerly,
// so with no broker running this yields a connect error — that is expected; the
// "not yet implemented" placeholder must be gone.
func TestNewCheckpointStoreMQTTIsWired(t *testing.T) {
	_, err := NewCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkMQTT},
		config.SinkConfig{Type: config.SinkMQTT, URL: "tcp://localhost:1883"},
		"mongodb-aas", slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("MQTT checkpoint store should be wired, got: %v", err)
	}
}

// The NATS checkpoint store is wired: NewCheckpointStore must attempt a real
// connection rather than returning "not yet implemented". The connection will
// fail when no NATS server is available, but the error must not be the placeholder.
func TestNewCheckpointStoreNATSIsWired(t *testing.T) {
	_, err := NewCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkNATS},
		config.SinkConfig{Type: config.SinkNATS, URL: "nats://localhost:4222"},
		"mongodb-aas", slog.Default())
	if err != nil && strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("NATS checkpoint store should be wired, got: %v", err)
	}
	// A connection error (server not running) is expected in a unit-test
	// environment — that is fine; "not yet implemented" is not.
}

// The Kafka checkpoint store is wired: NewCheckpointStore must construct a
// real store (kafka-go connects lazily, so this does no network I/O) that
// implements the provisioning hook Provision calls best-effort at startup.
func TestNewCheckpointStoreKafka(t *testing.T) {
	store, err := NewCheckpointStore(context.Background(),
		config.CheckpointConfig{Type: config.SinkKafka},
		config.SinkConfig{Type: config.SinkKafka, URL: "localhost:9092"},
		"mongodb-aas", slog.Default())
	if err != nil {
		t.Fatalf("NewCheckpointStore(kafka): %v", err)
	}
	defer store.Close()
	if _, ok := store.(CheckpointProvisioner); !ok {
		t.Errorf("kafka checkpoint store should implement EnsureTopic for provisioning")
	}
}
