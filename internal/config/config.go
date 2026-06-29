// Package config loads the adapter's runtime configuration from environment
// variables into a single validated Config struct.
//
// The adapter follows a 12-factor configuration model: every setting comes from
// the process environment, with no config files. Load reads the environment
// once at startup, applies defaults, validates enum values and required fields,
// and returns a Config ready to drive the composition root (#48).
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
)

// SourceType selects which AAS backend database the adapter watches.
type SourceType string

const (
	SourceMongoDB    SourceType = "mongodb"
	SourceCouchDB    SourceType = "couchdb"
	SourcePostgreSQL SourceType = "postgresql"
)

// SourceEntity selects which AAS entity the adapter watches. Every backend
// exposes a per-entity adapter (e.g. one MongoDB collection per entity), so the
// selection applies to all source types.
type SourceEntity string

const (
	EntityAAS                SourceEntity = "aas"
	EntitySubmodel           SourceEntity = "submodel"
	EntityConceptDescription SourceEntity = "conceptdescription"
)

// SinkType selects which message broker the adapter publishes to. It also
// selects the checkpoint store backend (see CheckpointConfig).
type SinkType string

const (
	SinkNATS  SinkType = "nats"
	SinkMQTT  SinkType = "mqtt"
	SinkKafka SinkType = "kafka"
)

// Encoding selects the wire encoding of the published IDTA event payload.
type Encoding string

const (
	EncodingJSON     Encoding = "json"
	EncodingJSONBlob Encoding = "json+blob"
)

// Config is the fully resolved adapter configuration. It is produced by Load
// and consumed by the composition root.
type Config struct {
	Source     SourceConfig
	Sink       SinkConfig
	Checkpoint CheckpointConfig
	Encoding   Encoding
	// MQTT carries MQTT-sink-specific tuning. It is populated for every sink
	// type (the QoS default is independent of SINK_TYPE) but only consulted
	// when SINK_TYPE=mqtt.
	MQTT     MQTTConfig
	LogLevel slog.Level
}

// MQTTConfig carries MQTT-sink-specific tuning. Only consulted when
// SINK_TYPE=mqtt.
type MQTTConfig struct {
	// QoS is the MQTT quality-of-service level (0, 1 or 2). Defaults to
	// mqtt.DefaultQoS (1, at-least-once) when SINK_MQTT_QOS is unset.
	QoS byte
}

// SourceConfig configures the database change-stream source.
type SourceConfig struct {
	// Type selects the backend (mongodb / couchdb / postgresql). Required.
	Type SourceType
	// Entity selects which AAS entity to watch (aas / submodel /
	// conceptdescription). Required.
	Entity SourceEntity
	// URI is the backend connection string. Required.
	URI string
	// Database overrides the database name. Empty means "derive from URI /
	// use the adapter default".
	Database string
	// Collection overrides the collection/table name. Empty means "use the
	// adapter default".
	Collection string
}

// SinkConfig configures the message-broker sink.
type SinkConfig struct {
	// Type selects the broker (nats / mqtt / kafka). Required.
	Type SinkType
	// URL is the broker connection URL. Required.
	URL string
	// Topic is the subject/topic/stream events are published to. Empty means
	// "use the sink default".
	Topic string
}

// CheckpointConfig selects the checkpoint store backend. The checkpoint store
// lives in the broker itself, so it defaults to the sink's broker.
type CheckpointConfig struct {
	// Type selects the checkpoint backend. Defaults to SinkConfig.Type.
	Type SinkType
	// Topic is the subject/topic/stream checkpoints are stored in. Empty means
	// "use the checkpoint store default".
	Topic string
}

// mqttDefaultQoS mirrors mqtt.DefaultQoS so the config package stays free of
// a sink dependency. Update both together if the default changes.
const mqttDefaultQoS byte = 1

// Load reads the configuration from environment variables, applies defaults,
// and validates it. A non-nil error means the configuration is unusable; the
// caller must not start the adapter.
func Load() (*Config, error) {
	qos, err := parseMQTTQoS(trimmed("SINK_MQTT_QOS"))
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		Source: SourceConfig{
			Type:       SourceType(enum("SOURCE_TYPE")),
			Entity:     SourceEntity(enum("SOURCE_ENTITY")),
			URI:        trimmed("SOURCE_URI"),
			Database:   trimmed("SOURCE_DATABASE"),
			Collection: trimmed("SOURCE_COLLECTION"),
		},
		Sink: SinkConfig{
			Type:  SinkType(enum("SINK_TYPE")),
			URL:   trimmed("SINK_URL"),
			Topic: trimmed("SINK_TOPIC"),
		},
		Checkpoint: CheckpointConfig{
			Type:  SinkType(enum("CHECKPOINT_TYPE")),
			Topic: trimmed("CHECKPOINT_TOPIC"),
		},
		Encoding: Encoding(enumDefault("PAYLOAD_ENCODING", string(EncodingJSON))),
		MQTT:     MQTTConfig{QoS: qos},
	}

	if cfg.Checkpoint.Type == "" {
		cfg.Checkpoint.Type = cfg.Sink.Type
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
func (c *Config) validate() error {
	switch c.Source.Type {
	case SourceMongoDB, SourceCouchDB, SourcePostgreSQL:
	case "":
		return fmt.Errorf("config: SOURCE_TYPE is required")
	default:
		return fmt.Errorf("config: invalid SOURCE_TYPE %q (want mongodb, couchdb or postgresql)", c.Source.Type)
	}
	switch c.Source.Entity {
	case EntityAAS, EntitySubmodel, EntityConceptDescription:
	case "":
		return fmt.Errorf("config: SOURCE_ENTITY is required")
	default:
		return fmt.Errorf("config: invalid SOURCE_ENTITY %q (want aas, submodel or conceptdescription)", c.Source.Entity)
	}
	if c.Source.URI == "" {
		return fmt.Errorf("config: SOURCE_URI is required")
	}

	if err := validateSinkType("SINK_TYPE", c.Sink.Type); err != nil {
		return err
	}
	if c.Sink.URL == "" {
		return fmt.Errorf("config: SINK_URL is required")
	}
	if err := validateSinkType("CHECKPOINT_TYPE", c.Checkpoint.Type); err != nil {
		return err
	}

	switch c.Encoding {
	case EncodingJSON, EncodingJSONBlob:
	default:
		return fmt.Errorf("config: invalid PAYLOAD_ENCODING %q (want json or json+blob)", c.Encoding)
	}
	return nil
}

func validateSinkType(envName string, t SinkType) error {
	switch t {
	case SinkNATS, SinkMQTT, SinkKafka:
		return nil
	case "":
		return fmt.Errorf("config: %s is required", envName)
	default:
		return fmt.Errorf("config: invalid %s %q (want nats, mqtt or kafka)", envName, t)
	}
}

// parseLogLevel maps a textual level (debug/info/warn/error) to slog.Level.
func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("config: invalid LOG_LEVEL %q (want debug, info, warn or error)", s)
	}
}

// parseMQTTQoS parses an optional SINK_MQTT_QOS value ("0", "1" or "2"). An
// empty input yields mqttDefaultQoS so the MQTT sink runs at-least-once by
// default, matching the mirror pipeline's durability contract.
func parseMQTTQoS(s string) (byte, error) {
	if s == "" {
		return mqttDefaultQoS, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 2 {
		return 0, fmt.Errorf("config: invalid SINK_MQTT_QOS %q (want 0, 1 or 2)", s)
	}
	return byte(n), nil
}

// trimmed returns the env var with surrounding whitespace removed. Case is
// preserved: it is used for values where case is significant (URIs, database /
// collection names, broker topics).
func trimmed(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

// enum returns the env var normalized for case-insensitive enum matching:
// surrounding whitespace removed and lower-cased. So SINK_TYPE=" NATS " and
// "nats" resolve to the same value.
func enum(key string) string {
	return strings.ToLower(trimmed(key))
}

// enumDefault is enum but falls back to def (already in canonical lower-case
// form) when the env var is unset or blank.
func enumDefault(key, def string) string {
	if v := enum(key); v != "" {
		return v
	}
	return def
}
