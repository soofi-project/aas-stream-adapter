package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// bridgeConfig returns a config that passes the bridge's own validation, for
// tests to break one aspect at a time.
func bridgeConfig() *config.Config {
	return &config.Config{
		Source:     config.SourceConfig{Type: config.SourceMongoDB, Entity: config.EntitySubmodel, URI: "mongodb://localhost:27017/aas"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "localhost:9092", Topic: "events"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
	}
}

// The bridge only supports the MongoDB backend so far: the PostgreSQL
// scanner's streaming tier has not landed, so the maintainer cannot seed a
// postgres change stream from its scan token.
func TestValidateBridgeConfigRejectsPostgres(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Source.Type = config.SourcePostgreSQL
	err := validateBridgeConfig(cfg)
	if err == nil || !strings.Contains(err.Error(), "SOURCE_TYPE") {
		t.Fatalf("expected SOURCE_TYPE error, got %v", err)
	}
}

// BasicEventElement routing only applies to submodel events; watching the AAS
// or ConceptDescription collections would drop everything.
func TestValidateBridgeConfigRequiresSubmodelEntity(t *testing.T) {
	for _, entity := range []config.SourceEntity{config.EntityAAS, config.EntityConceptDescription} {
		t.Run(string(entity), func(t *testing.T) {
			cfg := bridgeConfig()
			cfg.Source.Entity = entity
			err := validateBridgeConfig(cfg)
			if err == nil || !strings.Contains(err.Error(), "SOURCE_ENTITY") {
				t.Fatalf("expected SOURCE_ENTITY error, got %v", err)
			}
		})
	}
}

// The HTTP sink is fire-and-forget with no checkpoints and no per-message
// topic addressing — the bridge's durable, routed pipeline cannot run on it.
func TestValidateBridgeConfigRejectsHTTPSink(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Sink.Type = config.SinkHTTP
	cfg.Checkpoint.Type = ""
	err := validateBridgeConfig(cfg)
	if err == nil || !strings.Contains(err.Error(), "http") {
		t.Fatalf("expected http sink error, got %v", err)
	}
}

// The supported constellation (mongodb + submodel + broker sink) passes.
func TestValidateBridgeConfigAcceptsSupportedConstellation(t *testing.T) {
	for _, sink := range []config.SinkType{config.SinkKafka, config.SinkNATS, config.SinkMQTT} {
		t.Run(string(sink), func(t *testing.T) {
			cfg := bridgeConfig()
			cfg.Sink.Type = sink
			cfg.Checkpoint.Type = sink
			if err := validateBridgeConfig(cfg); err != nil {
				t.Fatalf("validateBridgeConfig = %v, want nil", err)
			}
		})
	}
}

// INDEX_CHECKPOINT_PATH overrides the default maintainer checkpoint location.
func TestLoadIndexCheckpointPath(t *testing.T) {
	t.Setenv("INDEX_CHECKPOINT_PATH", "")
	if got := loadIndexCheckpointPath(); got != defaultIndexCheckpointPath {
		t.Errorf("default path = %q, want %q", got, defaultIndexCheckpointPath)
	}
	t.Setenv("INDEX_CHECKPOINT_PATH", " /data/index-cp ")
	if got := loadIndexCheckpointPath(); got != "/data/index-cp" {
		t.Errorf("path = %q, want trimmed override", got)
	}
}

// run must surface the bridge validation error (not a panic) so the process
// exits non-zero.
func TestRunReturnsValidationError(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Source.Entity = config.EntityAAS
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "SOURCE_ENTITY") {
		t.Fatalf("expected validation error, got %v", err)
	}
}

// run must surface a failure to build the source as an error so the process
// exits non-zero and the orchestrator restarts it. A URI without a database
// fails in the source constructor before any network I/O.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Source.URI = "mongodb://localhost:27017" // no database in path
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}
