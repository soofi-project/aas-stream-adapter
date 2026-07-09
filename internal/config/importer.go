package config

import (
	"fmt"
	"log/slog"
)

// BrokerSourceConfig configures the broker the importer consumes events from
// (the IN counterpart of SinkConfig). Type reuses SinkType because the IN
// consumers mirror the OUT publishers broker by broker.
type BrokerSourceConfig struct {
	// Type selects the broker (kafka / nats). Required. MQTT has no IN
	// consumer yet.
	Type SinkType
	// URL is the broker connection URL. Required.
	URL string
	// Topic is the topic/subject events are consumed from. Required — the
	// importer must consume exactly the topic the OUT adapter publishes to,
	// so there is no safe default.
	Topic string
}

// ImporterConfig is the fully resolved configuration of the IN-mirror importer
// (cmd/importer): broker consumer → BaSyx apply. It is produced by
// LoadImporter and consumed by the importer's composition root.
type ImporterConfig struct {
	Source BrokerSourceConfig
	// TargetURL is the root of the target BaSyx AAS environment API the
	// consumed events are applied to. Required. Transport tuning
	// (APPLY_BASYX_TIMEOUT etc.) is loaded by the apply client itself.
	TargetURL string
	// Checkpoint selects where the consumer offset is persisted. The store
	// lives in the source broker — the importer's only broker connection —
	// so Type defaults to Source.Type and must match it when set explicitly.
	Checkpoint CheckpointConfig
	LogLevel   slog.Level
}

// LoadImporter reads the importer configuration from environment variables,
// applies defaults, and validates it. A non-nil error means the configuration
// is unusable; the caller must not start the importer.
func LoadImporter() (*ImporterConfig, error) {
	cfg := &ImporterConfig{
		Source: BrokerSourceConfig{
			Type:  SinkType(enum("SOURCE_TYPE")),
			URL:   trimmed("SOURCE_URL"),
			Topic: trimmed("SOURCE_TOPIC"),
		},
		TargetURL: trimmed("TARGET_URL"),
		Checkpoint: CheckpointConfig{
			Type:  SinkType(enum("CHECKPOINT_TYPE")),
			Topic: trimmed("CHECKPOINT_TOPIC"),
		},
	}

	if cfg.Checkpoint.Type == "" {
		cfg.Checkpoint.Type = cfg.Source.Type
	}

	level, err := parseLogLevel(enumDefault("LOG_LEVEL", "info"))
	if err != nil {
		return nil, err
	}
	cfg.LogLevel = level

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// validate checks required fields and enum values.
func (c *ImporterConfig) validate() error {
	switch c.Source.Type {
	case SinkKafka, SinkNATS:
	case "":
		return fmt.Errorf("config: SOURCE_TYPE is required")
	default:
		return fmt.Errorf("config: invalid SOURCE_TYPE %q (want kafka or nats — only brokers with an IN consumer)", c.Source.Type)
	}
	if c.Source.URL == "" {
		return fmt.Errorf("config: SOURCE_URL is required")
	}
	if c.Source.Topic == "" {
		return fmt.Errorf("config: SOURCE_TOPIC is required")
	}
	if c.TargetURL == "" {
		return fmt.Errorf("config: TARGET_URL is required")
	}
	if c.Checkpoint.Type != c.Source.Type {
		return fmt.Errorf("config: CHECKPOINT_TYPE %q must match SOURCE_TYPE %q (the checkpoint store lives in the source broker)", c.Checkpoint.Type, c.Source.Type)
	}
	return nil
}
