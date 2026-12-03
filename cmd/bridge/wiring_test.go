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

// postgresBridgeConfig mirrors bridgeConfig but for the PostgreSQL backend.
func postgresBridgeConfig() *config.Config {
	cfg := bridgeConfig()
	cfg.Source.Type = config.SourcePostgreSQL
	cfg.Source.URI = "postgres://localhost:5432/aas"
	return cfg
}

// The bridge accepts both the MongoDB and PostgreSQL backends: both scanners
// produce a resume token that seeds the maintainer's change stream.
func TestValidateBridgeConfigAcceptsPostgres(t *testing.T) {
	cfg := postgresBridgeConfig()
	if err := validateBridgeConfig(cfg); err != nil {
		t.Fatalf("validateBridgeConfig = %v, want nil", err)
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

// The pipeline selects a sink per event, so a sink map with several sinks is
// accepted, as is a single-sink map.
func TestValidateBridgeConfigSinkMap(t *testing.T) {
	entry := func(name string) config.SinkEntry {
		return config.SinkEntry{Name: name, Sink: config.SinkConfig{Type: config.SinkKafka, URL: "localhost:9092", Topic: name}}
	}
	cfg := bridgeConfig()
	cfg.Sinks = &config.SinksConfig{Path: "sinks.yaml", Default: "a", Sinks: []config.SinkEntry{entry("a")}}
	if err := validateBridgeConfig(cfg); err != nil {
		t.Fatalf("single-sink map: validateBridgeConfig = %v, want nil", err)
	}
	cfg.Sinks.Sinks = append(cfg.Sinks.Sinks, entry("b"))
	if err := validateBridgeConfig(cfg); err != nil {
		t.Fatalf("two-sink map: validateBridgeConfig = %v, want nil", err)
	}
}

// The supported constellations (mongodb or postgresql + submodel + broker
// sink) pass.
func TestValidateBridgeConfigAcceptsSupportedConstellation(t *testing.T) {
	configs := map[string]func() *config.Config{
		"mongodb":    bridgeConfig,
		"postgresql": postgresBridgeConfig,
	}
	for name, makeCfg := range configs {
		for _, sink := range []config.SinkType{config.SinkKafka, config.SinkNATS, config.SinkMQTT} {
			t.Run(name+"/"+string(sink), func(t *testing.T) {
				cfg := makeCfg()
				cfg.Sink.Type = sink
				cfg.Checkpoint.Type = sink
				if err := validateBridgeConfig(cfg); err != nil {
					t.Fatalf("validateBridgeConfig = %v, want nil", err)
				}
			})
		}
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

// run must reach the bridge's postgres-specific construction path — the one
// replica process all four PostgreSQL sources share — rather than falling
// through to wiring.NewSource. An unreachable host fails fast inside its
// replication connection setup, without a live database.
func TestRunReturnsBuildSourceErrorPostgres(t *testing.T) {
	cfg := postgresBridgeConfig()
	cfg.Source.URI = "postgres://localhost:1/nonexistent" // unreachable port, fails fast
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build postgres sources") {
		t.Fatalf("expected build postgres sources error, got %v", err)
	}
}

// The AAS pipeline source construction surfaces its own error context. Tested
// through buildAasSource rather than run(): run() constructs the submodel
// pipeline source first with the same connection parameters, so without a
// live MongoDB the submodel source always fails ("build source") before the
// AAS source is reached. A URI without a database fails in the constructor
// before any network I/O. (A live-DB dual-source test of run() is a known gap
// here, matching how pipeline_integration_test.go exercises mirror.Run
// directly rather than run's full errgroup.)
func TestBuildAasSourceError(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Source.URI = "mongodb://localhost:27017" // no database in path
	_, err := buildAasSource(context.Background(), cfg.Source, slog.Default(), nil)
	if err == nil || !strings.Contains(err.Error(), "build aas source") {
		t.Fatalf("expected build aas source error, got %v", err)
	}
}

// The Postgres branch must reach pgAAS.New — the "_bridge"-suffixed
// slot/publication path added so the bridge's AAS source does not collide
// with a separately-running cmd/adapter — rather than falling through to
// wiring.NewSource. An unreachable host fails fast inside pgAAS.New's
// replication connection setup, without a live database, proving this path is
// exercised for SOURCE_TYPE=postgresql.
func TestBuildAasSourceErrorPostgres(t *testing.T) {
	cfg := postgresBridgeConfig()
	cfg.Source.URI = "postgres://localhost:1/nonexistent" // unreachable port, fails fast
	_, err := buildAasSource(context.Background(), cfg.Source, slog.Default(), nil)
	if err == nil || !strings.Contains(err.Error(), "build aas source") {
		t.Fatalf("expected build aas source error, got %v", err)
	}
}

// The ConceptDescription pipeline source construction surfaces its own error
// context, mirroring TestBuildAasSourceError. Tested through
// buildConceptDescriptionSource rather than run() for the same reason: run()
// constructs the submodel and AAS pipeline sources first with the same
// connection parameters, so without a live MongoDB those always fail before
// the ConceptDescription source is reached.
func TestBuildConceptDescriptionSourceError(t *testing.T) {
	cfg := bridgeConfig()
	cfg.Source.URI = "mongodb://localhost:27017" // no database in path
	_, err := buildConceptDescriptionSource(context.Background(), cfg.Source, slog.Default(), nil)
	if err == nil || !strings.Contains(err.Error(), "build conceptdescription source") {
		t.Fatalf("expected build conceptdescription source error, got %v", err)
	}
}

// The Postgres branch must reach pgCD.New — the "_bridge"-suffixed
// slot/publication path added so the bridge's ConceptDescription source does
// not collide with a separately-running cmd/adapter — rather than falling
// through to wiring.NewSource. An unreachable host fails fast inside
// pgCD.New's replication connection setup, without a live database, proving
// this path is exercised for SOURCE_TYPE=postgresql.
func TestBuildConceptDescriptionSourceErrorPostgres(t *testing.T) {
	cfg := postgresBridgeConfig()
	cfg.Source.URI = "postgres://localhost:1/nonexistent" // unreachable port, fails fast
	_, err := buildConceptDescriptionSource(context.Background(), cfg.Source, slog.Default(), nil)
	if err == nil || !strings.Contains(err.Error(), "build conceptdescription source") {
		t.Fatalf("expected build conceptdescription source error, got %v", err)
	}
}

// The submodel source attaches post-images in the observable perspective
// only, and the caller's configuration is left as it was.
func TestBridgeSourceConfigAttachesPostImageForObservableOnly(t *testing.T) {
	for _, c := range []struct {
		perspective config.Perspective
		want        bool
	}{
		{"", false},
		{config.PerspectiveChange, false},
		{config.PerspectiveObservable, true},
	} {
		cfg := postgresBridgeConfig()
		cfg.Perspective = c.perspective
		src := bridgeSourceConfig(cfg)
		if src.AttachSubmodelPostImage != c.want {
			t.Errorf("perspective %q: AttachSubmodelPostImage = %v, want %v", c.perspective, src.AttachSubmodelPostImage, c.want)
		}
		if cfg.Source.AttachSubmodelPostImage {
			t.Errorf("perspective %q: the caller's configuration was changed", c.perspective)
		}
		if src.Type != cfg.Source.Type || src.URI != cfg.Source.URI {
			t.Errorf("perspective %q: source configuration not carried over: %+v", c.perspective, src)
		}
	}
}

// The bridge asks for the PostgreSQL prior image in both perspectives: the
// SME expansion diffs a submodel update against it (#264). The caller's
// configuration is left as it was.
func TestBridgeSourceConfigAttachesPriorImageInBothPerspectives(t *testing.T) {
	for _, p := range []config.Perspective{"", config.PerspectiveChange, config.PerspectiveObservable} {
		cfg := postgresBridgeConfig()
		cfg.Perspective = p
		if src := bridgeSourceConfig(cfg); !src.AttachSubmodelPriorImage {
			t.Errorf("perspective %q: AttachSubmodelPriorImage = false, want true", p)
		}
		if cfg.Source.AttachSubmodelPriorImage {
			t.Errorf("perspective %q: the caller's configuration was changed", p)
		}
	}
}

// READY_FILE is an adapter setting; the bridge reports it instead of leaving a
// health check waiting for a marker that never appears.
func TestAdapterOnlySettingsWarn(t *testing.T) {
	if w := adapterOnlySettings(&config.Config{ReadyFile: "/tmp/ready"}); len(w) != 1 || !strings.Contains(w[0], "READY_FILE") {
		t.Errorf("warnings = %v, want one naming READY_FILE", w)
	}
	if w := adapterOnlySettings(&config.Config{}); len(w) != 0 {
		t.Errorf("warnings = %v without READY_FILE, want none", w)
	}
}
