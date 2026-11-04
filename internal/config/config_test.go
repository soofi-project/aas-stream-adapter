package config_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// setRequired sets the minimal set of env vars a valid config needs, so each
// test can override individual vars without repeating the full set.
func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("SOURCE_TYPE", "mongodb")
	t.Setenv("SOURCE_ENTITY", "aas")
	t.Setenv("SOURCE_URI", "mongodb://localhost:27017/aas")
	t.Setenv("SINK_TYPE", "nats")
	t.Setenv("SINK_URL", "nats://localhost:4222")
}

func TestLoad_AllValuesSet(t *testing.T) {
	t.Setenv("SOURCE_TYPE", "mongodb")
	t.Setenv("SOURCE_ENTITY", "aas")
	t.Setenv("SOURCE_URI", "mongodb://localhost:27017/aas")
	t.Setenv("SOURCE_DATABASE", "aas")
	t.Setenv("SOURCE_COLLECTION", "aas-repo")
	t.Setenv("SINK_TYPE", "nats")
	t.Setenv("SINK_URL", "nats://localhost:4222")
	t.Setenv("SINK_TOPIC", "aas.events")
	t.Setenv("CHECKPOINT_TYPE", "nats")
	t.Setenv("CHECKPOINT_TOPIC", "aas.checkpoints")
	t.Setenv("PAYLOAD_ENCODING", "json+blob")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}

	if cfg.Source.Type != config.SourceMongoDB {
		t.Errorf("Source.Type = %q, want %q", cfg.Source.Type, config.SourceMongoDB)
	}
	if cfg.Source.Entity != config.EntityAAS {
		t.Errorf("Source.Entity = %q, want %q", cfg.Source.Entity, config.EntityAAS)
	}
	if cfg.Source.URI != "mongodb://localhost:27017/aas" {
		t.Errorf("Source.URI = %q", cfg.Source.URI)
	}
	if cfg.Source.Database != "aas" {
		t.Errorf("Source.Database = %q", cfg.Source.Database)
	}
	if got := cfg.Source.CollectionFor(config.EntityAAS); got != "aas-repo" {
		t.Errorf("CollectionFor(aas) = %q", got)
	}
	if cfg.Sink.Type != config.SinkNATS {
		t.Errorf("Sink.Type = %q, want %q", cfg.Sink.Type, config.SinkNATS)
	}
	if cfg.Sink.URL != "nats://localhost:4222" {
		t.Errorf("Sink.URL = %q", cfg.Sink.URL)
	}
	if cfg.Sink.Topic != "aas.events" {
		t.Errorf("Sink.Topic = %q", cfg.Sink.Topic)
	}
	if cfg.Checkpoint.Type != config.SinkNATS {
		t.Errorf("Checkpoint.Type = %q, want %q", cfg.Checkpoint.Type, config.SinkNATS)
	}
	if cfg.Checkpoint.Topic != "aas.checkpoints" {
		t.Errorf("Checkpoint.Topic = %q", cfg.Checkpoint.Topic)
	}
	if cfg.Encoding != config.EncodingJSONBlob {
		t.Errorf("Encoding = %q, want %q", cfg.Encoding, config.EncodingJSONBlob)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
}

func TestLoad_Defaults(t *testing.T) {
	setRequired(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}

	if cfg.Encoding != config.EncodingJSON {
		t.Errorf("Encoding default = %q, want %q", cfg.Encoding, config.EncodingJSON)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel default = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
	if cfg.Source.Database != "" || cfg.Source.AASCollection != "" || cfg.Source.SMCollection != "" || cfg.Source.CDCollection != "" {
		t.Errorf("Source name overrides should be empty, got db=%q aas=%q sm=%q cd=%q",
			cfg.Source.Database, cfg.Source.AASCollection, cfg.Source.SMCollection, cfg.Source.CDCollection)
	}
	if cfg.Checkpoint.Topic != "" {
		t.Errorf("Checkpoint.Topic default = %q, want empty (no config default)", cfg.Checkpoint.Topic)
	}
	if cfg.Perspective != config.PerspectiveChange {
		t.Errorf("Perspective default = %q, want %q", cfg.Perspective, config.PerspectiveChange)
	}
	if cfg.Metrics != config.MetricsOff {
		t.Errorf("Metrics default = %q, want %q (measurement off unless opted in)", cfg.Metrics, config.MetricsOff)
	}
}

func TestLoad_ObservablePerspectiveAccepted(t *testing.T) {
	setRequired(t)
	t.Setenv("EVENT_PERSPECTIVE", "  Observable ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Perspective != config.PerspectiveObservable {
		t.Errorf("Perspective = %q, want %q (case-insensitive)", cfg.Perspective, config.PerspectiveObservable)
	}
}

func TestLoad_MetricsLogAccepted(t *testing.T) {
	setRequired(t)
	t.Setenv("EVENT_METRICS", "  LOG ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Metrics != config.MetricsLog {
		t.Errorf("Metrics = %q, want %q (case-insensitive)", cfg.Metrics, config.MetricsLog)
	}
}

// The identity index has no opt-in: an unset IDENTITY_INDEX_DIR still yields a
// directory, so every deployment gets the index without anyone configuring it.
// Case and surrounding whitespace are preserved — it is a path, not an enum.
func TestLoad_IdentityIndexDir(t *testing.T) {
	setRequired(t) // no IDENTITY_INDEX_DIR
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Source.IdentityIndexDir != config.DefaultIdentityIndexDir {
		t.Errorf("IdentityIndexDir default = %q, want %q", cfg.Source.IdentityIndexDir, config.DefaultIdentityIndexDir)
	}

	t.Setenv("IDENTITY_INDEX_DIR", "  /data/Identity ")
	cfg, err = config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Source.IdentityIndexDir != "/data/Identity" {
		t.Errorf("IdentityIndexDir = %q, want %q", cfg.Source.IdentityIndexDir, "/data/Identity")
	}
}

// Pre-images are a requirement, so a plain start is the loss-free one and the
// lossy measurement mode is opt-in under a name that says what it is.
func TestLoad_LossyNoPreImagesIsOffByDefault(t *testing.T) {
	setRequired(t)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Source.EvaluationOnlyLossyNoPreImages {
		t.Error("EvaluationOnlyLossyNoPreImages is on by default; a plain start must keep pre-images")
	}
}

func TestLoad_LossyNoPreImagesAccepted(t *testing.T) {
	setRequired(t)
	t.Setenv("EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES", "  TRUE ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if !cfg.Source.EvaluationOnlyLossyNoPreImages {
		t.Error("EvaluationOnlyLossyNoPreImages = false, want true (case-insensitive)")
	}
}

// A blank value is what compose's ${X:-} produces; it is not a deployment
// still relying on the old switch.
func TestLoad_LegacyPreImagesSettingBlankIsIgnored(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_MONGO_PRE_IMAGES", "  ")
	if _, err := config.Load(); err != nil {
		t.Fatalf("Load() rejected a blank SOURCE_MONGO_PRE_IMAGES: %v", err)
	}
}

// PostgreSQL has no pre-image concept, so a leftover variable there is harmless.
func TestLoad_LegacyPreImagesSettingIgnoredForPostgres(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_TYPE", "postgresql")
	t.Setenv("SOURCE_MONGO_PRE_IMAGES", "off")
	if _, err := config.Load(); err != nil {
		t.Fatalf("Load() rejected the legacy variable for a PostgreSQL source: %v", err)
	}
}

// The legacy switch is reported even when something else is also wrong, so the
// meaning change cannot hide behind an unrelated validation error.
func TestLoad_LegacyPreImagesSettingWinsOverOtherErrors(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_MONGO_PRE_IMAGES", "off")
	t.Setenv("PAYLOAD_ENCODING", "xml")
	_, err := config.Load()
	if err == nil || !strings.Contains(err.Error(), "no longer supported") {
		t.Fatalf("Load() error = %v, want the legacy-switch error first", err)
	}
}

// A deployment that still sets the old switch must be told its meaning
// changed, not have the variable silently ignored.
func TestLoad_LegacyPreImagesSettingIsRejected(t *testing.T) {
	for _, v := range []string{"on", "off"} {
		t.Run(v, func(t *testing.T) {
			setRequired(t)
			t.Setenv("SOURCE_MONGO_PRE_IMAGES", v)

			_, err := config.Load()
			if err == nil {
				t.Fatalf("Load() accepted SOURCE_MONGO_PRE_IMAGES=%s", v)
			}
			for _, want := range []string{"SOURCE_MONGO_PRE_IMAGES", "no longer supported", "EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
		})
	}
}

// The index is on unless someone turns it off, and turning it off is a
// measurement mode. Both halves are asserted: a typo in the env name would
// otherwise leave the switch permanently on and the degraded arm of the
// evaluation silently measuring the same thing twice.
func TestLoad_IdentityIndexDefaultsToOn(t *testing.T) {
	setRequired(t) // no IDENTITY_INDEX

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Source.IdentityIndex != config.IdentityIndexOn {
		t.Errorf("Source.IdentityIndex default = %q, want %q", cfg.Source.IdentityIndex, config.IdentityIndexOn)
	}
}

func TestLoad_IdentityIndexOffAccepted(t *testing.T) {
	setRequired(t)
	t.Setenv("IDENTITY_INDEX", "  OFF ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Source.IdentityIndex != config.IdentityIndexOff {
		t.Errorf("Source.IdentityIndex = %q, want %q (case-insensitive)", cfg.Source.IdentityIndex, config.IdentityIndexOff)
	}
}

func TestLoad_RejectsUnknownIdentityIndex(t *testing.T) {
	setRequired(t)
	t.Setenv("IDENTITY_INDEX", "maybe")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted IDENTITY_INDEX=maybe, want an error")
	}
}

func TestLoad_ObservedCacheDefaultsToOn(t *testing.T) {
	setRequired(t) // no EVENT_PERSPECTIVE_CACHE

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.ObservedCache != config.ObservedCacheOn {
		t.Errorf("ObservedCache default = %q, want %q", cfg.ObservedCache, config.ObservedCacheOn)
	}
}

func TestLoad_ObservedCacheOffAccepted(t *testing.T) {
	setRequired(t)
	t.Setenv("EVENT_PERSPECTIVE_CACHE", "  OFF ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.ObservedCache != config.ObservedCacheOff {
		t.Errorf("ObservedCache = %q, want %q (case-insensitive)", cfg.ObservedCache, config.ObservedCacheOff)
	}
}

func TestLoad_RejectsUnknownObservedCache(t *testing.T) {
	setRequired(t)
	t.Setenv("EVENT_PERSPECTIVE_CACHE", "maybe")

	if _, err := config.Load(); err == nil {
		t.Fatal("Load() accepted EVENT_PERSPECTIVE_CACHE=maybe, want an error")
	}
}

func TestLoad_CheckpointDefaultsToSink(t *testing.T) {
	setRequired(t) // SINK_TYPE=nats, no CHECKPOINT_TYPE

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.Checkpoint.Type != config.SinkNATS {
		t.Errorf("Checkpoint.Type = %q, want it to default to Sink.Type %q", cfg.Checkpoint.Type, config.SinkNATS)
	}
}

func TestLoad_HTTPSinkNeedsNoCheckpoint(t *testing.T) {
	t.Setenv("SOURCE_TYPE", "mongodb")
	t.Setenv("SOURCE_ENTITY", "aas")
	t.Setenv("SOURCE_URI", "mongodb://localhost:27017/aas")
	t.Setenv("SINK_TYPE", "http")
	t.Setenv("SINK_URL", "http://localhost:8080/events")
	// no CHECKPOINT_TYPE set

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error for http sink without checkpoint: %v", err)
	}
	if cfg.Sink.Type != config.SinkHTTP {
		t.Errorf("Sink.Type = %q, want %q", cfg.Sink.Type, config.SinkHTTP)
	}
	// The http sink is eventing/fire-and-forget: no checkpoint backend must be
	// derived from the sink type.
	if cfg.Checkpoint.Type != "" {
		t.Errorf("Checkpoint.Type = %q, want empty for the http sink", cfg.Checkpoint.Type)
	}
}

func TestLoad_NormalizesCaseAndWhitespace(t *testing.T) {
	t.Setenv("SOURCE_TYPE", "  MongoDB  ")
	t.Setenv("SOURCE_ENTITY", "  Submodel ")
	t.Setenv("SOURCE_URI", "  mongodb://localhost:27017/aas  ")
	t.Setenv("SINK_TYPE", "NATS")
	t.Setenv("SINK_URL", "nats://localhost:4222")
	t.Setenv("CHECKPOINT_TYPE", "Nats")
	t.Setenv("PAYLOAD_ENCODING", "JSON+BLOB")
	t.Setenv("LOG_LEVEL", "  Debug ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}

	if cfg.Source.Type != config.SourceMongoDB {
		t.Errorf("Source.Type = %q, want %q (case-insensitive)", cfg.Source.Type, config.SourceMongoDB)
	}
	if cfg.Source.Entity != config.EntitySubmodel {
		t.Errorf("Source.Entity = %q, want %q (case-insensitive)", cfg.Source.Entity, config.EntitySubmodel)
	}
	if cfg.Source.URI != "mongodb://localhost:27017/aas" {
		t.Errorf("Source.URI = %q, want surrounding whitespace trimmed", cfg.Source.URI)
	}
	if cfg.Sink.Type != config.SinkNATS {
		t.Errorf("Sink.Type = %q, want %q (case-insensitive)", cfg.Sink.Type, config.SinkNATS)
	}
	if cfg.Checkpoint.Type != config.SinkNATS {
		t.Errorf("Checkpoint.Type = %q, want %q (case-insensitive)", cfg.Checkpoint.Type, config.SinkNATS)
	}
	if cfg.Encoding != config.EncodingJSONBlob {
		t.Errorf("Encoding = %q, want %q (case-insensitive)", cfg.Encoding, config.EncodingJSONBlob)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want %v (case-insensitive)", cfg.LogLevel, slog.LevelDebug)
	}
}

func TestLoad_Errors(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string // overrides applied after setRequired
		wantSub string
	}{
		{"missing source type", map[string]string{"SOURCE_TYPE": ""}, "SOURCE_TYPE is required"},
		{"invalid source type", map[string]string{"SOURCE_TYPE": "redis"}, "invalid SOURCE_TYPE"},
		{"missing source entity", map[string]string{"SOURCE_ENTITY": ""}, "SOURCE_ENTITY is required"},
		{"invalid source entity", map[string]string{"SOURCE_ENTITY": "shell"}, "invalid SOURCE_ENTITY"},
		{"missing source uri", map[string]string{"SOURCE_URI": ""}, "SOURCE_URI is required"},
		{"missing sink type", map[string]string{"SINK_TYPE": ""}, "SINK_TYPE is required"},
		{"invalid sink type", map[string]string{"SINK_TYPE": "rabbitmq"}, "invalid SINK_TYPE"},
		{"missing sink url", map[string]string{"SINK_URL": ""}, "SINK_URL is required"},
		{"invalid checkpoint type", map[string]string{"CHECKPOINT_TYPE": "rabbitmq"}, "invalid CHECKPOINT_TYPE"},
		{"http not a checkpoint backend", map[string]string{"CHECKPOINT_TYPE": "http"}, "invalid CHECKPOINT_TYPE"},
		{"http sink missing url", map[string]string{"SINK_TYPE": "http", "SINK_URL": ""}, "SINK_URL is required"},
		{"checkpoint set for http sink", map[string]string{"SINK_TYPE": "http", "CHECKPOINT_TYPE": "kafka"}, "must not be set for the http sink"},
		{"invalid encoding", map[string]string{"PAYLOAD_ENCODING": "xml"}, "invalid PAYLOAD_ENCODING"},
		{"invalid perspective", map[string]string{"EVENT_PERSPECTIVE": "both"}, "invalid EVENT_PERSPECTIVE"},
		{"invalid metrics", map[string]string{"EVENT_METRICS": "statsd"}, "invalid EVENT_METRICS"},
		{"invalid lossy switch", map[string]string{"EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES": "yes"}, "invalid EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES"},
		{"invalid log level", map[string]string{"LOG_LEVEL": "verbose"}, "invalid LOG_LEVEL"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			_, err := config.Load()
			if err == nil {
				t.Fatalf("Load() = nil error, want error containing %q", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestLoad_CollectionAliasFollowsSourceEntity(t *testing.T) {
	for _, entity := range []config.SourceEntity{config.EntityAAS, config.EntitySubmodel, config.EntityConceptDescription} {
		t.Run(string(entity), func(t *testing.T) {
			setRequired(t)
			t.Setenv("SOURCE_ENTITY", string(entity))
			t.Setenv("SOURCE_COLLECTION", "  custom  ")

			cfg, err := config.Load()
			if err != nil {
				t.Fatalf("Load() returned error: %v", err)
			}
			for _, e := range []config.SourceEntity{config.EntityAAS, config.EntitySubmodel, config.EntityConceptDescription} {
				want := ""
				if e == entity {
					want = "custom"
				}
				if got := cfg.Source.CollectionFor(e); got != want {
					t.Errorf("CollectionFor(%s) = %q, want %q", e, got, want)
				}
			}
		})
	}
}

// A copy of the source config with Entity switched (what cmd/bridge does for
// its AAS and ConceptDescription sources) must not inherit the alias.
func TestLoad_CollectionAliasDoesNotLeakIntoSwitchedEntity(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_COLLECTION", "submodel-service")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	sw := cfg.Source
	sw.Entity = config.EntityAAS
	if got := sw.CollectionFor(sw.Entity); got != "" {
		t.Errorf("switched to aas: CollectionFor = %q, want empty", got)
	}
	if got := cfg.Source.CollectionFor(config.EntitySubmodel); got != "submodel-service" {
		t.Errorf("CollectionFor(submodel) = %q", got)
	}
}

func TestLoad_PerEntityCollections(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_AAS_COLLECTION", "my-aas")
	t.Setenv("SOURCE_SM_COLLECTION", "my-sm")
	t.Setenv("SOURCE_CD_COLLECTION", " my-cd ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	for e, want := range map[config.SourceEntity]string{
		config.EntityAAS: "my-aas", config.EntitySubmodel: "my-sm", config.EntityConceptDescription: "my-cd",
	} {
		if got := cfg.Source.CollectionFor(e); got != want {
			t.Errorf("CollectionFor(%s) = %q, want %q", e, got, want)
		}
	}
}

func TestLoad_CollectionAliasSameValueIsNoConflict(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_SM_COLLECTION", "same")
	t.Setenv("SOURCE_COLLECTION", "same")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if got := cfg.Source.CollectionFor(config.EntitySubmodel); got != "same" {
		t.Errorf("CollectionFor(submodel) = %q", got)
	}
}

// The alias only concerns the SOURCE_ENTITY entity: another entity's variable
// next to it is the normal shared-block case, not a conflict, and wins for
// its own entity.
func TestLoad_CollectionAliasWithOtherEntityVariable(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_COLLECTION", "sm-alias")
	t.Setenv("SOURCE_AAS_COLLECTION", "my-aas")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if got := cfg.Source.CollectionFor(config.EntityAAS); got != "my-aas" {
		t.Errorf("CollectionFor(aas) = %q", got)
	}
	if got := cfg.Source.CollectionFor(config.EntitySubmodel); got != "sm-alias" {
		t.Errorf("CollectionFor(submodel) = %q", got)
	}
}

func TestLoad_CollectionAliasConflictNamesBothVariables(t *testing.T) {
	for entity, perEntity := range map[string]string{
		"aas":                "SOURCE_AAS_COLLECTION",
		"submodel":           "SOURCE_SM_COLLECTION",
		"conceptdescription": "SOURCE_CD_COLLECTION",
	} {
		t.Run(entity, func(t *testing.T) {
			setRequired(t)
			t.Setenv("SOURCE_ENTITY", entity)
			t.Setenv(perEntity, "one")
			t.Setenv("SOURCE_COLLECTION", "two")

			_, err := config.Load()
			if err == nil {
				t.Fatal("Load() = nil, want conflict error")
			}
			for _, want := range []string{perEntity, "SOURCE_COLLECTION"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %s", err, want)
				}
			}
		})
	}
}

func TestLoad_BlankCollectionAliasIsIgnored(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_SM_COLLECTION", "my-sm")
	t.Setenv("SOURCE_COLLECTION", "   ")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if got := cfg.Source.CollectionFor(config.EntitySubmodel); got != "my-sm" {
		t.Errorf("CollectionFor(submodel) = %q", got)
	}
}

// PostgreSQL ignores the collection settings, so a conflicting pair must not
// block the start.
func TestLoad_CollectionAliasConflictIgnoredForPostgres(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_TYPE", "postgresql")
	t.Setenv("SOURCE_URI", "postgres://localhost:5432/aas")
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_SM_COLLECTION", "one")
	t.Setenv("SOURCE_COLLECTION", "two")

	if _, err := config.Load(); err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
}

// With PostgreSQL the alias is not applied at all.
func TestLoad_CollectionAliasNotAppliedForPostgres(t *testing.T) {
	setRequired(t)
	t.Setenv("SOURCE_TYPE", "postgresql")
	t.Setenv("SOURCE_URI", "postgres://localhost:5432/aas")
	t.Setenv("SOURCE_ENTITY", "submodel")
	t.Setenv("SOURCE_COLLECTION", "alias")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if got := cfg.Source.CollectionFor(config.EntitySubmodel); got != "" {
		t.Errorf("CollectionFor(submodel) = %q, want empty", got)
	}
}
