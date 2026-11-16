// Package config loads the adapter's runtime configuration from environment
// variables into a single validated Config struct.
//
// The adapter follows a 12-factor configuration model: every setting comes from
// the process environment, with no config files. Load reads the environment
// once at startup, applies defaults, validates enum values and required fields,
// and returns a Config ready to drive the composition root.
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

// IdentityIndex selects whether the PostgreSQL submodel source keeps its
// identity index (IDENTITY_INDEX). It names a capture mechanism the source needs
// in order to describe a change the way it was at commit time, and it can be
// turned off to measure what happens without it.
type IdentityIndex string

const (
	// IdentityIndexOn (default): maintain the index, so an element's owner and
	// idShort path are resolved as of the commit being decoded.
	IdentityIndexOn IdentityIndex = "on"
	// IdentityIndexOff: do not open the index, degrading every identity lookup
	// to the live query against the current database state. That query answers
	// as of *now*, not as of the commit, so a change that was committed before
	// a rename is published under the name the element carries by the time the
	// backlog reaches it, and a change to an element that has since been
	// deleted resolves to nothing and is dropped.
	//
	// This is a measurement mode, not an operating mode. It exists so the
	// write-path evaluation can show that the index is what keeps events
	// correctly addressed, by running the same workload with and without it.
	IdentityIndexOff IdentityIndex = "off"
)

// ObservedCache selects whether the bridge materializes the full observed-
// subtree cache PerspectiveObservable's relChangeBelow case reads from
// (EVENT_PERSPECTIVE_CACHE). Only meaningful when Perspective ==
// PerspectiveObservable; ignored otherwise (change perspective never
// consults the cache).
type ObservedCache string

const (
	// ObservedCacheOn (default): materialize the cache, trading memory
	// (proportional to registered ancestor-BEEs' observed subtrees) and
	// barrier-wait latency for observable-perspective payloads that carry
	// the full current state on a descendant change.
	ObservedCacheOn ObservedCache = "on"
	// ObservedCacheOff: skip the cache and its seed-reader connection.
	// relChangeBelow falls back to today's changed-child-only payload, and
	// the create/update Barrier is not gated for SmeCreated/SmeUpdated/
	// SmeDeleted events.
	ObservedCacheOff ObservedCache = "off"
)

// DefaultIdentityIndexDir is where the PostgreSQL submodel source keeps its
// identity index when IDENTITY_INDEX_DIR is unset. Relative on purpose: a local
// run writes beside the binary, while the container image sets the variable to
// the writable /data volume.
const DefaultIdentityIndexDir = "data"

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
	Source     SourceConfig
	Sink       SinkConfig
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

	// ObservedCache selects whether cmd/bridge materializes the full
	// observed-subtree cache (EVENT_PERSPECTIVE_CACHE). Only meaningful when
	// Perspective == PerspectiveObservable. Defaults to ObservedCacheOn.
	ObservedCache ObservedCache

	// AASRepoURL is the reachable URL of the AAS repository (BaSyx
	// aas-environment). Used by downstream consumers of adapter events (e.g. the
	// Neo4j knowledge-graph mirror) to resolve AAS API calls. Optional — the
	// adapter does not consume this field itself.
	AASRepoURL string
	// SMRepoURL is the reachable URL of the Submodel repository (BaSyx
	// submodel-service). Used by downstream consumers of adapter events (e.g.
	// the Neo4j knowledge-graph mirror) to resolve Submodel API calls. Optional
	// — the adapter does not consume this field itself.
	SMRepoURL string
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
	// IdentityIndexDir is the directory holding the PostgreSQL submodel
	// source's identity index (IDENTITY_INDEX_DIR). Defaults to "data"; the
	// container image pins it to /data, the same writable location the
	// bridge's index checkpoint uses.
	//
	// A directory, not a file: the file name is derived from the replication
	// slot, because bbolt locks its file exclusively and the adapter, the
	// bridge pipeline and the bridge's index maintainer are separate instances
	// with distinct slots. Sharing one file across them would make all but the
	// first fail to start after the lock timeout.
	//
	// Ignored by the MongoDB source, whose pre-images carry the element's path
	// in the change event itself, and by the PostgreSQL AAS and
	// ConceptDescription sources, which have no surrogate keys to resolve.
	IdentityIndexDir string
	// IdentityIndex selects whether the PostgreSQL submodel source maintains
	// that index at all (IDENTITY_INDEX). Defaults to IdentityIndexOn. Ignored
	// by the same sources that ignore IdentityIndexDir.
	IdentityIndex IdentityIndex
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

			IdentityIndexDir: trimmedDefault("IDENTITY_INDEX_DIR", DefaultIdentityIndexDir),
			IdentityIndex:    IdentityIndex(enumDefault("IDENTITY_INDEX", string(IdentityIndexOn))),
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
		Encoding:      Encoding(enumDefault("PAYLOAD_ENCODING", string(EncodingJSON))),
		Perspective:   Perspective(enumDefault("EVENT_PERSPECTIVE", string(PerspectiveChange))),
		ObservedCache: ObservedCache(enumDefault("EVENT_PERSPECTIVE_CACHE", string(ObservedCacheOn))),

		Metrics: Metrics(enumDefault("EVENT_METRICS", string(MetricsOff))),

		AASRepoURL: trimmed("AAS_REPO_URL"),
		SMRepoURL:  trimmed("SM_REPO_URL"),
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
	cfg.ReadyFile = os.Getenv("READY_FILE")

	if err := cfg.validate(); err != nil {
		return nil, err
	}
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
		return fmt.Errorf("config: invalid EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES %q (want true or false)", trimmed("EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES"))
	}
	switch c.Source.IdentityIndex {
	case IdentityIndexOn, IdentityIndexOff:
	default:
		return fmt.Errorf("config: invalid IDENTITY_INDEX %q (want on or off)", c.Source.IdentityIndex)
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

	switch c.ObservedCache {
	case ObservedCacheOn, ObservedCacheOff:
	default:
		return fmt.Errorf("config: invalid EVENT_PERSPECTIVE_CACHE %q (want on or off)", c.ObservedCache)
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

// trimmedDefault is trimmed but falls back to def when the env var is unset or
// blank. Used for path-like settings whose in-binary default is relative (so a
// local run writes beside the binary) and whose container default is absolute
// (so it lands on the mounted volume) — see the Dockerfile.
func trimmedDefault(key, def string) string {
	if v := trimmed(key); v != "" {
		return v
	}
	return def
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
