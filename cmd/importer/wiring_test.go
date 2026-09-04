package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// Constructor dispatch (IN consumers, applier, checkpoint stores) is covered
// in internal/wiring, the shared construction layer.

// importerCheckpointName must derive distinct keys for two importer instances
// consuming the same SOURCE_TOPIC into different TARGET_URLs — the collision
// this helper exists to prevent (see its doc comment).
func TestImporterCheckpointNameDistinguishesTargets(t *testing.T) {
	a := importerCheckpointName("kafka-in:aas-events", "http://basyx-staging:8081")
	b := importerCheckpointName("kafka-in:aas-events", "http://basyx-dr:8081")
	if a == b {
		t.Fatalf("importerCheckpointName should differ by target, got %q for both", a)
	}
}

// sanitizeForCheckpointKey must not let scheme separators, port colons, or
// path slashes from a target URL reach checkpoint backends that reject them
// (e.g. NATS JetStream KV keys, MQTT topic segments).
func TestSanitizeForCheckpointKey(t *testing.T) {
	got := sanitizeForCheckpointKey("http://basyx:8081/aas")
	for _, forbidden := range []string{":", "/"} {
		if strings.Contains(got, forbidden) {
			t.Errorf("sanitizeForCheckpointKey(%q) = %q, still contains %q", "http://basyx:8081/aas", got, forbidden)
		}
	}
}

// run must surface a failure to build the source as an error (not a panic) so
// the process exits non-zero and Kubernetes restarts it. The NATS consumer
// connects eagerly, so an unreachable broker fails in the build step.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := &config.ImporterConfig{
		Source:     config.BrokerSourceConfig{Type: config.SinkNATS, URL: "nats://127.0.0.1:1", Topic: "aas.events"},
		TargetURL:  "http://localhost:8081",
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS},
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}

// run must surface a failure to build the applier (e.g. invalid transport
// tuning from the environment) as an error.
func TestRunReturnsBuildApplierError(t *testing.T) {
	t.Setenv("APPLY_BASYX_TIMEOUT", "banana")
	cfg := &config.ImporterConfig{
		// kafka consumer connects lazily, so the build reaches the applier
		Source:     config.BrokerSourceConfig{Type: config.SinkKafka, URL: "localhost:9092", Topic: "aas-events"},
		TargetURL:  "http://localhost:8081",
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build applier") {
		t.Fatalf("expected build applier error, got %v", err)
	}
}
