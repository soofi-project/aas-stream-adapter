// Package config loads the adapter's runtime configuration from environment
// variables into a single validated Config struct.
//
// The adapter follows a 12-factor configuration model: every setting comes from
// the process environment, with no config files. Load reads the environment
// once at startup, applies defaults, validates enum values and required fields,
// and returns a Config ready to drive the composition root.
//
// The one exception is the bridge's sink map (SINKS_FILE, see SinksConfig):
// named sinks with lists of messageBroker references do not fit flat
// variables. Without the file the single sink comes from SINK_* as before.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// SourceType selects which AAS backend database the adapter watches.
type SourceType string

const (
	SourceMongoDB    SourceType = "mongodb"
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
	// SinkHTTP is the IDTA HTTP REST push sink. Unlike the broker sinks it is an
	// eventing (fire-and-forget) transport with no checkpoint store, so it is
	// valid for SINK_TYPE but not as a CHECKPOINT_TYPE backend.
	SinkHTTP SinkType = "http"
)

// Encoding selects the wire encoding of the published IDTA event payload.
type Encoding string

const (
	EncodingJSON       Encoding = "json"
	EncodingJSONString Encoding = "json+string"
	EncodingJSONBase64 Encoding = "json+base64"
	EncodingJSONBlob   Encoding = "json+blob"
)

// Perspective selects what the bridge delivers per matched BasicEventElement
// registration (EVENT_PERSPECTIVE). Kept as its own type here so the
// route package does not depend on config; the wiring converts.
type Perspective string

const (
	// PerspectiveChange (default): deliver the observed change at its native
	// granularity.
	PerspectiveChange Perspective = "change"
	// PerspectiveObservable (opt-in): translate each change into the
	// registered observable's lifecycle.
	PerspectiveObservable Perspective = "observable"
)

// ContentRead selects where the PostgreSQL sources read an event's content
// and identity from (SOURCE_CONTENT_READ).
type ContentRead string

const (
	// ContentReadReplica (default): from the log-fed replica, inside the
	// transaction that applies the commit — the state of the commit itself.
	ContentReadReplica ContentRead = "replica"
	// ContentReadLive: from the primary at processing time, the read-back
	// the replica exists to remove. A lagging adapter then publishes the
	// state of now, not of the commit: values written by later commits,
	// paths after a later rename, and nothing at all for an element that has
	// since been deleted. The replica is still applied and the outbox still
	// used, so only the read differs.
	//
	// This is a measurement mode, not an operating mode: it lets the
	// evaluation show, with the same workload, that the replica is what keeps
	// events correct.
	ContentReadLive ContentRead = "live"
)

// Metrics selects whether the pipeline records per-change timing spans
// (EVENT_METRICS). Off is the default so the adapter's timing behaviour is
// unchanged unless a run opts in; the ordering harness opts in to attribute
// spans to its ground-truth commits.
type Metrics string

const (
	// MetricsOff (default): record no spans. The adapter behaves exactly as
	// before.
	MetricsOff Metrics = "off"
	// MetricsLog: emit one structured log line per span on stderr, joined to
	// commits by commit_time. The ordering harness parses these.
	MetricsLog Metrics = "log"
)

// Config is the fully resolved adapter configuration. It is produced by Load
// and consumed by the composition root.
type Config struct {
	Source SourceConfig
	// Sink is the single sink, or with a sink map the default sink. The
	// checkpoint store connects through it either way.
	Sink SinkConfig
	// Sinks is the bridge's sink map from SINKS_FILE, nil without the file.
	// Only cmd/bridge accepts it.
	Sinks      *SinksConfig
	Checkpoint CheckpointConfig
	Encoding   Encoding
	LogLevel   slog.Level

	// ReadyFile (READY_FILE), when set, is the marker file the adapter writes once
	// its source is observing changes and removes at start and shutdown. Empty
	// (the default) disables the signal.
	ReadyFile string

	// Metrics selects whether the pipeline records per-change timing spans
	// (EVENT_METRICS). Defaults to MetricsOff.
	Metrics Metrics

	// Perspective is only consumed by cmd/bridge; the adapter's passthrough
	// routing has no registrations to translate against.
	Perspective Perspective

	// Warnings lists settings Load accepted but ignores, for the binary to log
	// once its logger is configured: an obsolete variable an existing
	// deployment may still set, or one that does not apply to the configured
	// source, must neither stop it nor pass silently.
	Warnings []string
}

// SourceConfig configures the database change-stream source.
type SourceConfig struct {
	// Type selects the backend (mongodb / postgresql). Required.
	Type SourceType
	// Entity selects which AAS entity to watch (aas / submodel /
	// conceptdescription). Required.
	Entity SourceEntity
	// URI is the backend connection string. Required.
	URI string
	// Database overrides the database name. Empty means "derive from URI /
	// use the adapter default".
	Database string
	// AASCollection, SMCollection and CDCollection override the MongoDB
	// collection of the AAS, submodel and concept-description source
	// (SOURCE_AAS_COLLECTION, SOURCE_SM_COLLECTION, SOURCE_CD_COLLECTION).
	// Empty means "use the source's default" (aas-repo, submodel-repo,
	// cd-repo). Read them through CollectionFor.
	//
	// The alias SOURCE_COLLECTION is resolved once in Load: it is folded into
	// the field of the entity named by SOURCE_ENTITY and nowhere else, so a
	// copy of this struct with Entity switched (as cmd/bridge does for its AAS
	// and ConceptDescription sources) never inherits it.
	//
	// Ignored by the PostgreSQL sources, which read fixed tables.
	AASCollection string
	SMCollection  string
	CDCollection  string
	// EvaluationOnlyLossyNoPreImages (EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=true)
	// is a measurement-only switch. The MongoDB sources require change-stream
	// pre-images and refuse to start without them; this switch clears them on
	// purpose, so the write-path evaluation can attribute their cost. The
	// sources then read each document back when the event is fetched, which
	// returns the state of now, not of the commit, and lose values under
	// concurrent writes. It must never be set in a deployment, and it is
	// absent from the chart and the deployment compose files. Ignored by the
	// PostgreSQL source.
	EvaluationOnlyLossyNoPreImages bool
	// ReplicaURI is the DSN of the PostgreSQL sources' replica database
	// (SOURCE_REPLICA_URI). Required for SOURCE_TYPE=postgresql. The replica
	// is a separate database — by default on its own PostgreSQL instance,
	// one per process (enforced with an advisory lock, replica.LockReplica) —
	// migrated by BaSyx' configuration service at the primary's version. Its
	// role needs ownership of the replica's tables and
	// GRANT SET ON PARAMETER session_replication_role (PostgreSQL 15+).
	ReplicaURI string
	// ReplicaReseed (SOURCE_REPLICA_RESEED=1) permits re-seeding a replica
	// that cannot resume from its slot. Changes committed between the
	// replica's last position and the new seed produce no events, so it is an
	// explicit operator decision, never automatic.
	ReplicaReseed bool
	// ContentRead selects where PostgreSQL event content is read from
	// (SOURCE_CONTENT_READ). Defaults to ContentReadReplica.
	ContentRead ContentRead
	// AttachSubmodelPostImage makes the submodel source set the whole
	// submodel as the commit left it on every element event. It is not read
	// from the environment: cmd/bridge sets it for
	// EVENT_PERSPECTIVE=observable, whose translation extracts the observed
	// container from that post-image, and cmd/adapter never does. It only
	// enlarges events (on PostgreSQL the outbox rows); element payloads never
	// read it.
	AttachSubmodelPostImage bool
	// AttachSubmodelPriorImage makes the PostgreSQL submodel source set the
	// whole submodel as it was before the commit on the SmUpdated of a
	// commit on the submodel row and on a SmDeleted. It is not read from the
	// environment: cmd/bridge sets it, whose SME expansion diffs such an
	// update against it and which routes a delete from the
	// BasicEventElements it declared, and cmd/adapter never does. It is ignored with
	// SOURCE_CONTENT_READ=live, where no pre-commit state is read, and by
	// MongoDB, whose source diffs against its own pre-images.
	AttachSubmodelPriorImage bool
}

// SinkConfig configures the message-broker sink.
type SinkConfig struct {
	// Type selects the sink (nats / mqtt / kafka / http). Required.
	Type SinkType
	// URL is the sink connection URL (broker URL, or the HTTP target endpoint
	// for the http sink). Required.
	URL string
	// Topic is the subject/topic/stream events are published to. Empty means
	// "use the sink default". Ignored by the http sink.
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

// Load reads the configuration from environment variables, applies defaults,
// and validates it. A non-nil error means the configuration is unusable; the
// caller must not start the adapter.
func Load() (*Config, error) {
	// SOURCE_MONGO_PRE_IMAGES=off used to be a deployment setting. Pre-images are
	// now required, so an existing deployment that still sets the variable must
	// learn that its meaning changed rather than have it silently ignored. Checked first so no other
	// error can hide it; a blank value (compose's `${X:-}`) does not count.
	if trimmed("SOURCE_MONGO_PRE_IMAGES") != "" && enum("SOURCE_TYPE") != string(SourcePostgreSQL) {
		return nil, fmt.Errorf("config: SOURCE_MONGO_PRE_IMAGES is no longer supported: the MongoDB sources require change-stream pre-images; remove it (the measurement-only EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=true switch exists for the write-path evaluation and loses values)")
	}
	cfg := &Config{
		Source: SourceConfig{
			Type:                           SourceType(enum("SOURCE_TYPE")),
			Entity:                         SourceEntity(enum("SOURCE_ENTITY")),
			URI:                            trimmed("SOURCE_URI"),
			Database:                       trimmed("SOURCE_DATABASE"),
			AASCollection:                  trimmed("SOURCE_AAS_COLLECTION"),
			SMCollection:                   trimmed("SOURCE_SM_COLLECTION"),
			CDCollection:                   trimmed("SOURCE_CD_COLLECTION"),
			EvaluationOnlyLossyNoPreImages: enum("EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES") == "true",

			ReplicaURI:    trimmed("SOURCE_REPLICA_URI"),
			ReplicaReseed: trimmed("SOURCE_REPLICA_RESEED") == "1",
			ContentRead:   ContentRead(enumDefault("SOURCE_CONTENT_READ", string(ContentReadReplica))),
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
		Encoding:    Encoding(enumDefault("PAYLOAD_ENCODING", string(EncodingJSON))),
		Perspective: Perspective(enumDefault("EVENT_PERSPECTIVE", string(PerspectiveChange))),

		Metrics: Metrics(enumDefault("EVENT_METRICS", string(MetricsOff))),
	}

	// AAS_REPO_URL and SM_REPO_URL were read but never used: no value ever
	// left the adapter. A deployment that still sets them is told so.
	for _, k := range []string{"AAS_REPO_URL", "SM_REPO_URL"} {
		if trimmed(k) != "" {
			cfg.Warnings = append(cfg.Warnings, k+" is not used by the adapter and is ignored; remove it")
		}
	}

	// EVENT_PERSPECTIVE_CACHE switched the observable perspective's
	// observed-subtree cache. The perspective now reads the observable from
	// each event's own post-image, so there is nothing left to switch; a
	// deployment that still sets it starts and is told so.
	if trimmed("EVENT_PERSPECTIVE_CACHE") != "" {
		cfg.Warnings = append(cfg.Warnings,
			"EVENT_PERSPECTIVE_CACHE is no longer used and is ignored: the observable perspective reads the observable from each event's post-image; remove it")
	}

	// A sink map replaces SINK_TYPE, SINK_URL and SINK_TOPIC: its default
	// sink becomes cfg.Sink, so the checkpoint defaulting and every sink rule
	// below apply to it unchanged. Setting both would leave one of them
	// silently ignored, so it is an error. Tuning variables such as
	// SINK_MQTT_QOS stay global and may be set next to the file. A blank
	// value (compose's `${X:-}`) counts as unset.
	if path := trimmed("SINKS_FILE"); path != "" {
		for _, k := range []string{"SINK_TYPE", "SINK_URL", "SINK_TOPIC"} {
			if trimmed(k) != "" {
				return nil, fmt.Errorf("config: %s must not be set together with SINKS_FILE: the sink map's default sink replaces it", k)
			}
		}
		sinks, err := LoadSinksFile(path)
		if err != nil {
			return nil, err
		}
		cfg.Sinks = sinks
		cfg.Sink = sinks.DefaultEntry().Sink
		cfg.Warnings = append(cfg.Warnings, sinks.Warnings...)
	}

	// The HTTP sink is a fire-and-forget eventing transport with no checkpoint
	// store, so its checkpoint type is left unset (and not validated). Broker
	// sinks default the checkpoint store to their own broker.
	if cfg.Checkpoint.Type == "" && cfg.Sink.Type != SinkHTTP {
		cfg.Checkpoint.Type = cfg.Sink.Type
	}

	level, err := parseLogLevel(enumDefault("LOG_LEVEL", "info"))
	if err != nil {
		return nil, err
	}
	cfg.LogLevel = level
	cfg.ReadyFile = trimmed("READY_FILE")

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.Warnings = append(cfg.Warnings, inapplicableSourceSettings(cfg.Source.Type)...)
	// PostgreSQL reads fixed tables and ignores all collection settings, so a
	// conflicting pair there is harmless and must not block the start.
	if cfg.Source.Type == SourceMongoDB {
		if err := cfg.Source.applyCollectionAlias(trimmed("SOURCE_COLLECTION")); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

// CollectionFor returns the collection override for the given entity, or ""
// when the source should use its default.
func (s SourceConfig) CollectionFor(e SourceEntity) string {
	switch e {
	case EntityAAS:
		return s.AASCollection
	case EntitySubmodel:
		return s.SMCollection
	case EntityConceptDescription:
		return s.CDCollection
	}
	return ""
}

// applyCollectionAlias folds the legacy SOURCE_COLLECTION into the per-entity
// field of s.Entity. If that field is also set to a different value, the
// configuration is ambiguous and rejected. Must run after Entity is validated.
func (s *SourceConfig) applyCollectionAlias(alias string) error {
	if alias == "" {
		return nil
	}
	var field *string
	var name string
	switch s.Entity {
	case EntityAAS:
		field, name = &s.AASCollection, "SOURCE_AAS_COLLECTION"
	case EntitySubmodel:
		field, name = &s.SMCollection, "SOURCE_SM_COLLECTION"
	case EntityConceptDescription:
		field, name = &s.CDCollection, "SOURCE_CD_COLLECTION"
	default:
		return nil
	}
	if *field != "" && *field != alias {
		return fmt.Errorf("config: %s=%q conflicts with SOURCE_COLLECTION=%q (SOURCE_COLLECTION is the alias for SOURCE_ENTITY=%s); set only one", name, *field, alias, s.Entity)
	}
	*field = alias
	return nil
}

// postgresOnly and mongoOnly list settings that one source type reads and the
// other ignores.
var (
	postgresOnly = []string{"SOURCE_REPLICA_URI", "SOURCE_REPLICA_RESEED", "SOURCE_CONTENT_READ"}
	mongoOnly    = []string{"SOURCE_DATABASE", "SOURCE_COLLECTION", "SOURCE_AAS_COLLECTION", "SOURCE_SM_COLLECTION",
		"SOURCE_CD_COLLECTION", "EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES", "SOURCE_MONGO_PRE_IMAGES"}
)

// inapplicableSourceSettings returns a warning for each setting that is set
// (not blank) but ignored by source type t. They are warnings, not errors: a
// compose file may share one environment block between a MongoDB and a
// PostgreSQL service. For the same reason their values are validated only for
// the source type that reads them.
func inapplicableSourceSettings(t SourceType) []string {
	ignored, other := postgresOnly, SourcePostgreSQL
	if t == SourcePostgreSQL {
		ignored, other = mongoOnly, SourceMongoDB
	}
	var warnings []string
	for _, k := range ignored {
		if trimmed(k) != "" {
			warnings = append(warnings, fmt.Sprintf("%s applies to SOURCE_TYPE=%s only and is ignored with SOURCE_TYPE=%s", k, other, t))
		}
	}
	return warnings
}

// validatePostgres checks the PostgreSQL sources' replica settings.
func (s SourceConfig) validatePostgres() error {
	// The bbolt identity index is gone: identity now comes from the replica.
	// A deployment that still sets the variables must learn that rather than
	// have them silently ignored.
	for _, k := range []string{"IDENTITY_INDEX", "IDENTITY_INDEX_DIR"} {
		if s.Type == SourcePostgreSQL && trimmed(k) != "" {
			return fmt.Errorf("config: %s is no longer supported: the PostgreSQL sources resolve identity "+
				"and content from the log-fed replica (SOURCE_REPLICA_URI); remove it. "+
				"The measurement-only contrast mode is SOURCE_CONTENT_READ=live", k)
		}
	}
	if s.Type != SourcePostgreSQL {
		return nil // the settings below are PostgreSQL-only (inapplicableSourceSettings)
	}
	switch s.ContentRead {
	case ContentReadReplica, ContentReadLive:
	default:
		return fmt.Errorf("config: invalid SOURCE_CONTENT_READ %q (want replica or live)", s.ContentRead)
	}
	switch trimmed("SOURCE_REPLICA_RESEED") {
	case "", "0", "1":
	default:
		return fmt.Errorf("config: invalid SOURCE_REPLICA_RESEED %q (want 1 to permit a re-seed)", trimmed("SOURCE_REPLICA_RESEED"))
	}
	if s.ReplicaURI == "" {
		return fmt.Errorf("config: SOURCE_REPLICA_URI is required for SOURCE_TYPE=postgresql: the PostgreSQL " +
			"sources build every event from a log-fed replica database (migrated by BaSyx' configuration service " +
			"at the primary's version)")
	}
	return nil
}

// validate checks required fields and enum values.
func (c *Config) validate() error {
	switch c.Source.Type {
	case SourceMongoDB, SourcePostgreSQL:
	case "":
		return fmt.Errorf("config: SOURCE_TYPE is required")
	default:
		return fmt.Errorf("config: invalid SOURCE_TYPE %q (want mongodb or postgresql)", c.Source.Type)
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
	switch enum("EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES") {
	case "", "true", "false":
	default:
		if c.Source.Type != SourceMongoDB {
			break // MongoDB-only (inapplicableSourceSettings)
		}
		return fmt.Errorf("config: invalid EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES %q (want true or false)", trimmed("EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES"))
	}
	if err := c.Source.validatePostgres(); err != nil {
		return err
	}

	if err := validateSinkType("SINK_TYPE", c.Sink.Type, true); err != nil {
		return err
	}
	if c.Sink.URL == "" {
		return fmt.Errorf("config: SINK_URL is required")
	}
	// The HTTP sink has no checkpoint store (eventing/fire-and-forget). Broker
	// sinks require a broker checkpoint backend; the http sink must not carry
	// one — an explicitly set CHECKPOINT_TYPE is a misconfiguration (the user
	// likely expects durability they won't get) rather than silently ignored.
	if c.Sink.Type == SinkHTTP {
		if c.Checkpoint.Type != "" {
			return fmt.Errorf("config: CHECKPOINT_TYPE must not be set for the http sink (it is fire-and-forget, no checkpoint)")
		}
	} else if err := validateSinkType("CHECKPOINT_TYPE", c.Checkpoint.Type, false); err != nil {
		return err
	} else if c.Checkpoint.Type != c.Sink.Type {
		// The checkpoint store lives in the broker itself (see CheckpointConfig
		// doc comment), so wiring always connects it using the sink's own URL.
		// A CHECKPOINT_TYPE naming a different broker would make it dial
		// SINK_URL with the wrong client, a confusing connection failure
		// instead of this clear config-time error.
		if c.Sinks != nil {
			return fmt.Errorf("config: CHECKPOINT_TYPE %q must match the type %q of the default sink %q in SINKS_FILE (the checkpoint store connects through it)", c.Checkpoint.Type, c.Sink.Type, c.Sinks.Default)
		}
		return fmt.Errorf("config: CHECKPOINT_TYPE %q must match SINK_TYPE %q (the checkpoint store connects via SINK_URL)", c.Checkpoint.Type, c.Sink.Type)
	}

	switch c.Encoding {
	case EncodingJSON, EncodingJSONString, EncodingJSONBase64, EncodingJSONBlob:
	default:
		return fmt.Errorf("config: invalid PAYLOAD_ENCODING %q (want json, json+string, json+base64 or json+blob)", c.Encoding)
	}

	switch c.Perspective {
	case PerspectiveChange, PerspectiveObservable:
	default:
		return fmt.Errorf("config: invalid EVENT_PERSPECTIVE %q (want change or observable)", c.Perspective)
	}

	switch c.Metrics {
	case MetricsOff, MetricsLog:
	default:
		return fmt.Errorf("config: invalid EVENT_METRICS %q (want off or log)", c.Metrics)
	}
	return nil
}

// validateSinkType validates a sink/checkpoint backend selector. allowHTTP
// permits the eventing HTTP sink, which is a valid SINK_TYPE but not a valid
// CHECKPOINT_TYPE (it has no checkpoint store).
func validateSinkType(envName string, t SinkType, allowHTTP bool) error {
	switch t {
	case SinkNATS, SinkMQTT, SinkKafka:
		return nil
	case SinkHTTP:
		if allowHTTP {
			return nil
		}
		return fmt.Errorf("config: invalid %s %q (want nats, mqtt or kafka)", envName, t)
	case "":
		return fmt.Errorf("config: %s is required", envName)
	default:
		if allowHTTP {
			return fmt.Errorf("config: invalid %s %q (want nats, mqtt, kafka or http)", envName, t)
		}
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
