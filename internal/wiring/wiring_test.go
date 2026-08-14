package wiring

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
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
			}, slog.Default(), nil)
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
			}, slog.Default(), nil)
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

// The MQTT sink is wired: NewPublisher must attempt a real connection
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

// NewWholeEntitySubmodelSource requires the submodel entity and dispatches to
// both MongoDB and PostgreSQL backends. Entity mismatch must fire for any backend.
func TestNewWholeEntitySubmodelSourceEntityMismatch(t *testing.T) {
	cases := []config.SourceType{config.SourceMongoDB, config.SourcePostgreSQL}
	for _, sourceType := range cases {
		t.Run(string(sourceType), func(t *testing.T) {
			_, err := NewWholeEntitySubmodelSource(context.Background(), config.SourceConfig{
				Type:   sourceType,
				Entity: config.EntityAAS, // wrong entity
				URI:    "mongodb://localhost:27017/aas",
			}, slog.Default(), nil)
			if err == nil {
				t.Fatal("expected entity-mismatch error")
			}
			if !strings.Contains(err.Error(), "requires the submodel entity") {
				t.Errorf("error should mention submodel requirement, got: %v", err)
			}
		})
	}
}

// NewWholeEntitySubmodelSource dispatches to PostgreSQL for SourcePostgreSQL
// with submodel entity. The postgres adapter will fail to connect to an
// unreachable database, but that proves the PostgreSQL branch was reached
// and attempted construction with the right shape.
func TestNewWholeEntitySubmodelSourcePostgreSQL(t *testing.T) {
	_, err := NewWholeEntitySubmodelSource(context.Background(), config.SourceConfig{
		Type:   config.SourcePostgreSQL,
		Entity: config.EntitySubmodel,
		URI:    "postgres://localhost:5432/aas?sslmode=disable",
	}, slog.Default(), nil)
	if err == nil {
		t.Fatal("expected connection error for unreachable database")
	}
	if strings.Contains(err.Error(), "not yet implemented") {
		t.Errorf("postgres whole-entity source should be wired, got: %v", err)
	}
	// A connection error (server not running) is expected in a unit-test
	// environment — that is fine; "not yet implemented" is not.
}

// NewWholeEntitySubmodelSource rejects unsupported backends.
func TestNewWholeEntitySubmodelSourceUnsupportedBackend(t *testing.T) {
	_, err := NewWholeEntitySubmodelSource(context.Background(), config.SourceConfig{
		Type:   config.SourceType("unknown"),
		Entity: config.EntitySubmodel,
		URI:    "mongodb://localhost:27017/aas",
	}, slog.Default(), nil)
	if err == nil {
		t.Fatal("expected unsupported backend error")
	}
	if !strings.Contains(err.Error(), "unsupported backend") {
		t.Errorf("error should mention unsupported backend, got: %v", err)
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

// The zero-cost contract of measurement: the default configuration must yield a
// nil recorder, so the sources' and pipelines' `if spans != nil` guards skip
// every timestamp and decode on the hot path. A non-nil discard recorder here
// would silently re-enable all of that bookkeeping — the bug this test pins.
func TestNewSpanRecorderDefaultIsNil(t *testing.T) {
	r, stop := NewSpanRecorder(config.Config{}, slog.Default())
	if r != nil {
		t.Errorf("NewSpanRecorder(default) = non-nil recorder, want nil so the hot path stays untouched")
	}
	if stop == nil {
		t.Fatal("NewSpanRecorder(default) returned a nil stop function; callers defer it unconditionally")
	}
	stop()
}

// EVENT_METRICS=log must yield a recorder that emits; the value is asserted via
// the enabled configuration path rather than the internals.
func TestNewSpanRecorderLog(t *testing.T) {
	cfg := config.Config{Metrics: config.MetricsLog}
	r, stop := NewSpanRecorder(cfg, slog.Default())
	if r == nil {
		t.Fatal("NewSpanRecorder(metrics=log) = nil, want a recording recorder")
	}
	stop()
}

// The recorder handed to the pipeline must not write on the caller's goroutine:
// a synchronous writer puts the log driver inside the sequential pipeline and
// inflates the very latency the spans are meant to attribute. Asserting the
// asynchronous wrapper here is the cheap standing guard against that regression.
func TestNewSpanRecorderLogIsAsynchronous(t *testing.T) {
	cfg := config.Config{Metrics: config.MetricsLog}
	r, stop := NewSpanRecorder(cfg, slog.Default())
	defer stop()
	if _, ok := r.(*measure.AsyncRecorder); !ok {
		t.Errorf("NewSpanRecorder(metrics=log) = %T, want *measure.AsyncRecorder so the write leaves the hot path", r)
	}
}
