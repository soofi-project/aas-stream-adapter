package config_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// setImporterRequired sets the minimal set of env vars a valid importer config
// needs, so each test can override individual vars without repeating the set.
func setImporterRequired(t *testing.T) {
	t.Helper()
	t.Setenv("SOURCE_TYPE", "kafka")
	t.Setenv("SOURCE_URL", "localhost:9092")
	t.Setenv("SOURCE_TOPIC", "aas-events")
	t.Setenv("TARGET_URL", "http://localhost:8081")
}

func TestLoadImporter_AllValuesSet(t *testing.T) {
	t.Setenv("SOURCE_TYPE", "nats")
	t.Setenv("SOURCE_URL", "nats://localhost:4222")
	t.Setenv("SOURCE_TOPIC", "aas.events")
	t.Setenv("TARGET_URL", "http://localhost:8081")
	t.Setenv("CHECKPOINT_TYPE", "nats")
	t.Setenv("CHECKPOINT_TOPIC", "aas.checkpoints")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := config.LoadImporter()
	if err != nil {
		t.Fatalf("LoadImporter() returned error: %v", err)
	}

	if cfg.Source.Type != config.SinkNATS {
		t.Errorf("Source.Type = %q, want %q", cfg.Source.Type, config.SinkNATS)
	}
	if cfg.Source.URL != "nats://localhost:4222" {
		t.Errorf("Source.URL = %q", cfg.Source.URL)
	}
	if cfg.Source.Topic != "aas.events" {
		t.Errorf("Source.Topic = %q", cfg.Source.Topic)
	}
	if cfg.TargetURL != "http://localhost:8081" {
		t.Errorf("TargetURL = %q", cfg.TargetURL)
	}
	if cfg.Checkpoint.Type != config.SinkNATS {
		t.Errorf("Checkpoint.Type = %q, want %q", cfg.Checkpoint.Type, config.SinkNATS)
	}
	if cfg.Checkpoint.Topic != "aas.checkpoints" {
		t.Errorf("Checkpoint.Topic = %q", cfg.Checkpoint.Topic)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
}

func TestLoadImporter_Defaults(t *testing.T) {
	setImporterRequired(t)

	cfg, err := config.LoadImporter()
	if err != nil {
		t.Fatalf("LoadImporter() returned error: %v", err)
	}

	if cfg.Checkpoint.Type != config.SinkKafka {
		t.Errorf("Checkpoint.Type default = %q, want the source type %q", cfg.Checkpoint.Type, config.SinkKafka)
	}
	if cfg.Checkpoint.Topic != "" {
		t.Errorf("Checkpoint.Topic default = %q, want empty (store default)", cfg.Checkpoint.Topic)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel default = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
}

func TestLoadImporter_RequiredFields(t *testing.T) {
	cases := []struct {
		missing string
		wantMsg string
	}{
		{"SOURCE_TYPE", "SOURCE_TYPE"},
		{"SOURCE_URL", "SOURCE_URL"},
		{"SOURCE_TOPIC", "SOURCE_TOPIC"},
		{"TARGET_URL", "TARGET_URL"},
	}
	for _, tc := range cases {
		t.Run(tc.missing, func(t *testing.T) {
			setImporterRequired(t)
			t.Setenv(tc.missing, "")

			_, err := config.LoadImporter()
			if err == nil {
				t.Fatalf("LoadImporter() succeeded despite missing %s", tc.missing)
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Errorf("error %q should mention %s", err, tc.wantMsg)
			}
		})
	}
}

// Only the brokers with an IN consumer (kafka, nats) are valid source types;
// mqtt, http and the database backends are not.
func TestLoadImporter_InvalidSourceType(t *testing.T) {
	for _, invalid := range []string{"mqtt", "http", "mongodb"} {
		t.Run(invalid, func(t *testing.T) {
			setImporterRequired(t)
			t.Setenv("SOURCE_TYPE", invalid)

			_, err := config.LoadImporter()
			if err == nil || !strings.Contains(err.Error(), "SOURCE_TYPE") {
				t.Fatalf("expected SOURCE_TYPE error for %q, got %v", invalid, err)
			}
		})
	}
}

// The checkpoint store lives in the source broker (the importer's only broker
// connection), so a CHECKPOINT_TYPE differing from SOURCE_TYPE is a
// misconfiguration that must fail at startup.
func TestLoadImporter_CheckpointTypeMustMatchSource(t *testing.T) {
	setImporterRequired(t) // kafka source
	t.Setenv("CHECKPOINT_TYPE", "nats")

	_, err := config.LoadImporter()
	if err == nil || !strings.Contains(err.Error(), "CHECKPOINT_TYPE") {
		t.Fatalf("expected CHECKPOINT_TYPE error, got %v", err)
	}
}

// Enum matching is case-insensitive and whitespace-tolerant, like Load.
func TestLoadImporter_EnumNormalization(t *testing.T) {
	setImporterRequired(t)
	t.Setenv("SOURCE_TYPE", " KAFKA ")

	cfg, err := config.LoadImporter()
	if err != nil {
		t.Fatalf("LoadImporter() returned error: %v", err)
	}
	if cfg.Source.Type != config.SinkKafka {
		t.Errorf("Source.Type = %q, want %q", cfg.Source.Type, config.SinkKafka)
	}
}
