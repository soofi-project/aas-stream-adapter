package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// Constructor dispatch (sources, publishers, checkpoint stores) is covered in
// internal/wiring, the shared construction layer of both binaries.

// run must surface a failure to build the source as an error (not a panic) so
// the process exits non-zero and Kubernetes restarts it.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourcePostgreSQL, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}
