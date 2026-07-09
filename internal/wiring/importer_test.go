package wiring

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// The Kafka IN consumer is wired: NewInSource must construct a real consumer
// (kafka-go connects lazily, so this does no network I/O).
func TestNewInSourceKafka(t *testing.T) {
	src, err := NewInSource(config.BrokerSourceConfig{
		Type:  config.SinkKafka,
		URL:   "localhost:9092",
		Topic: "aas-events",
	}, slog.Default())
	if err != nil {
		t.Fatalf("NewInSource(kafka): %v", err)
	}
	if !strings.Contains(src.Name(), "kafka-in") {
		t.Errorf("Name() = %q, want a kafka IN consumer", src.Name())
	}
}

// The NATS IN consumer is wired: NewInSource must attempt a real connection
// (the NATS consumer connects eagerly) rather than reporting an unknown
// backend. A connection error is expected without a running server.
func TestNewInSourceNATSIsWired(t *testing.T) {
	_, err := NewInSource(config.BrokerSourceConfig{
		Type:  config.SinkNATS,
		URL:   "nats://localhost:4222",
		Topic: "aas.events",
	}, slog.Default())
	if err != nil && strings.Contains(err.Error(), "unknown") {
		t.Errorf("NATS IN consumer should be wired, got: %v", err)
	}
}

func TestNewInSourceUnknownType(t *testing.T) {
	_, err := NewInSource(config.BrokerSourceConfig{
		Type:  config.SinkMQTT,
		URL:   "tcp://localhost:1883",
		Topic: "aas/events",
	}, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("expected unknown-backend error for mqtt, got %v", err)
	}
}

// NewApplier builds the BaSyx apply client from the target URL, reading its
// transport tuning (timeout, attempts, suppression) from the environment.
func TestNewApplier(t *testing.T) {
	pub, err := NewApplier("http://localhost:8081", slog.Default())
	if err != nil {
		t.Fatalf("NewApplier: %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "apply-basyx") {
		t.Errorf("Name() = %q, want the basyx applier", pub.Name())
	}
}

// Environment tuning errors must surface at construction, not be ignored.
func TestNewApplierInvalidTuning(t *testing.T) {
	t.Setenv("APPLY_BASYX_TIMEOUT", "banana")
	_, err := NewApplier("http://localhost:8081", slog.Default())
	if err == nil || !strings.Contains(err.Error(), "APPLY_BASYX_TIMEOUT") {
		t.Fatalf("expected APPLY_BASYX_TIMEOUT error, got %v", err)
	}
}
