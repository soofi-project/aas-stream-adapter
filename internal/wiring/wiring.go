// Package wiring builds the shared plumbing components (sources, publishers,
// checkpoint stores) from the loaded configuration. It is the construction
// layer both binaries compose on: cmd/adapter (passthrough mirror) and
// cmd/bridge (BasicEventElement-driven routing) differ only in their routing
// policy and composition root, not in how these components are built.
package wiring

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	httpsink "github.com/soofi-project/aas-stream-adapter/internal/sink/http"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	mqttsink "github.com/soofi-project/aas-stream-adapter/internal/sink/mqtt"
	natssink "github.com/soofi-project/aas-stream-adapter/internal/sink/nats"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
	pgAAS "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/aas"
	pgCD "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgsource"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// NewBootstrapLogger builds the JSON-handler logger main() installs before
// config.Load/LoadImporter runs, so a config-load error comes out in the same
// JSON format as every later log line instead of falling back to a
// differently-shaped default logger. Shared by all three binaries (adapter,
// bridge, importer) so the bootstrap shape stays identical across them.
func NewBootstrapLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, nil))
}

// NewLogger builds the JSON-handler logger main() installs once the
// configured log level is known, replacing the bootstrap logger.
func NewLogger(level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

// NewSource constructs the SourceAdapter selected by the configuration.
// spans is forwarded to adapters that support per-commit timing spans
// (submodel sources); other adapters ignore it. Pass the recorder from
// NewSpanRecorder, or nil to disable measurement.
func NewSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SourceMongoDB:
		return newMongoSource(ctx, cfg, logger, spans)
	case config.SourcePostgreSQL:
		return newPostgresSource(ctx, cfg, logger, spans)
	default:
		return nil, fmt.Errorf("unknown source backend %q", cfg.Type)
	}
}

// NewSpanRecorder constructs the span recorder selected by the configuration,
// with a stop function the caller defers.
//
// EVENT_METRICS=off (the default) yields a nil recorder and a no-op stop, so
// the unconfigured pipeline records nothing and keeps its previous timing
// behaviour — the adapters guard on a nil recorder and skip every
// timestamp/decode in the hot path.
//
// EVENT_METRICS=log yields the structured-log recorder the ordering harness
// parses off the process stderr, wrapped in measure.AsyncRecorder so the log
// write happens on its own goroutine. The wrapping is not optional: writing the
// line inline puts the log driver inside the sequential pipeline and inflates
// the latency being measured (see measure.AsyncRecorder). stop drains the queue
// so the last commits' spans are not lost at shutdown.
func NewSpanRecorder(cfg config.Config, logger *slog.Logger) (measure.Recorder, func()) {
	if cfg.Metrics != config.MetricsLog {
		return nil, func() {}
	}
	rec := measure.NewAsyncRecorder(measure.NewLogRecorder(logger), 0, logger)
	return rec, rec.Close
}

// NewWholeEntitySubmodelSource builds the submodel source in whole-entity mode
// (Config.WholeEntityEvents): no differential expansion, every change carries
// the full submodel. The bridge's index maintainer uses it — re-extracting
// BasicEventElement registrations needs the whole document, and an
// element-level event would leave the index stale. The configuration
// must select the submodel entity (the bridge validates this); MongoDB and
// PostgreSQL are both supported backends.
func NewWholeEntitySubmodelSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	if cfg.Entity != config.EntitySubmodel {
		return nil, fmt.Errorf("whole-entity source requires the submodel entity, got %s/%s", cfg.Type, cfg.Entity)
	}
	switch cfg.Type {
	case config.SourceMongoDB:
		return submodel.New(ctx, submodel.Config{
			URI:               cfg.URI,
			DatabaseName:      cfg.Database,
			CollectionName:    cfg.CollectionFor(config.EntitySubmodel),
			Logger:            logger,
			WholeEntityEvents: true,
			Metrics:           spans,
		})
	case config.SourcePostgreSQL:
		// On PostgreSQL the maintainer is a stream of the bridge's single
		// replica process (NewPostgresBridgeSources), not a source of its own:
		// a second slot would mean a second multi-gigabyte replica.
		return nil, fmt.Errorf("whole-entity source: on PostgreSQL the maintainer stream comes from NewPostgresBridgeSources")
	default:
		return nil, fmt.Errorf("whole-entity source: unsupported backend %q", cfg.Type)
	}
}

// newMongoSource selects the MongoDB adapter for the configured AAS entity.
//
// The adapters require change-stream pre-images and refuse to start without
// them. EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=true is the one exception: it turns
// pre-images off on their collection for the write-path evaluation, degrading
// them to whole-entity events read back at fetch time, which loses values.
func newMongoSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	lossy := cfg.EvaluationOnlyLossyNoPreImages
	switch cfg.Entity {
	case config.EntityAAS:
		return aas.New(ctx, aas.Config{
			URI:              cfg.URI,
			DatabaseName:     cfg.Database,
			CollectionName:   cfg.CollectionFor(config.EntityAAS),
			Logger:           logger,
			LossyNoPreImages: lossy,
		})
	case config.EntitySubmodel:
		return submodel.New(ctx, submodel.Config{
			URI:              cfg.URI,
			DatabaseName:     cfg.Database,
			CollectionName:   cfg.CollectionFor(config.EntitySubmodel),
			Logger:           logger,
			LossyNoPreImages: lossy,
			AttachPostImage:  cfg.AttachSubmodelPostImage,
			Metrics:          spans,
		})
	case config.EntityConceptDescription:
		return conceptdescription.New(ctx, conceptdescription.Config{
			URI:              cfg.URI,
			DatabaseName:     cfg.Database,
			CollectionName:   cfg.CollectionFor(config.EntityConceptDescription),
			Logger:           logger,
			LossyNoPreImages: lossy,
		})
	default:
		return nil, fmt.Errorf("unknown source entity %q", cfg.Entity)
	}
}

// PostgreSQL outbox stream names. Each logical source a process wires is one
// stream of that process's replica engine.
const (
	PGStreamSubmodel           = "submodel"
	PGStreamAAS                = "aas"
	PGStreamConceptDescription = "conceptdescription"
	PGStreamMaintainer         = "maintainer"
)

// pgStream returns the stream spec of a logical PostgreSQL source.
// The post- and prior-image options of cfg (AttachSubmodelPostImage,
// AttachSubmodelPriorImage) apply to the submodel stream only. The prior
// image is never attached with SOURCE_CONTENT_READ=live: that mode reads
// the primary, where the commit is already visible, so the "prior" state
// would be the post state.
func pgStream(name string, logger *slog.Logger, cfg config.SourceConfig) pgsource.Stream {
	switch name {
	case PGStreamAAS:
		d := pgAAS.NewDeriver(logger)
		d.ReadsLive = cfg.ContentRead == config.ContentReadLive
		return pgsource.Stream{Name: name, SourceName: pgAAS.SourceName,
			Deriver: d, ReplicaIdentityFull: pgAAS.ReplicaIdentityFullTables}
	case PGStreamConceptDescription:
		return pgsource.Stream{Name: name, SourceName: pgCD.SourceName, Deriver: pgCD.NewDeriver(logger)}
	case PGStreamMaintainer:
		m := pgSubmodel.NewDeriver(true, logger)
		m.ReadsLive = cfg.ContentRead == config.ContentReadLive
		return pgsource.Stream{Name: name, SourceName: pgSubmodel.SourceName + "-maintainer",
			Deriver: m, ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables}
	default:
		d := pgSubmodel.NewDeriver(false, logger)
		d.AttachPostImage = cfg.AttachSubmodelPostImage
		d.AttachPriorImage = cfg.AttachSubmodelPriorImage && cfg.ContentRead != config.ContentReadLive
		d.ReadsLive = cfg.ContentRead == config.ContentReadLive
		return pgsource.Stream{Name: name, SourceName: pgSubmodel.SourceName,
			Deriver: d, ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables}
	}
}

// openPostgres opens one process's replica engine with the given streams.
func openPostgres(ctx context.Context, cfg config.SourceConfig, slot string, streams []string, logger *slog.Logger, spans measure.Recorder) (*pgsource.Process, error) {
	specs := make([]pgsource.Stream, len(streams))
	for i, s := range streams {
		specs[i] = pgStream(s, logger, cfg)
	}
	return pgsource.Open(ctx, pgsource.Config{
		PrimaryURI: cfg.URI,
		ReplicaURI: cfg.ReplicaURI,
		Slot:       slot,
		Reseed:     cfg.ReplicaReseed,
		Live:       cfg.ContentRead == config.ContentReadLive,
		Streams:    specs,
		Metrics:    spans,
		Logger:     logger,
	})
}

// newPostgresSource builds the adapter's PostgreSQL source: one replica
// engine with the single stream for the configured entity. Its slot is named
// after the entity, so adapters for different entities on one database have
// their own slots (and replicas).
func newPostgresSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	var stream string
	switch cfg.Entity {
	case config.EntityAAS:
		stream = PGStreamAAS
	case config.EntitySubmodel:
		stream = PGStreamSubmodel
	case config.EntityConceptDescription:
		stream = PGStreamConceptDescription
	default:
		return nil, fmt.Errorf("unknown postgres source entity %q", cfg.Entity)
	}
	p, err := openPostgres(ctx, cfg, "aas_replica_"+stream, []string{stream}, logger, spans)
	if err != nil {
		return nil, err
	}
	src, err := p.Source(stream)
	if err != nil {
		p.Close()
		return nil, err
	}
	return src, nil
}

// PostgresBridgeSources are the bridge's four PostgreSQL sources, all streams
// of one replica engine on one slot.
type PostgresBridgeSources struct {
	Submodel, AAS, ConceptDescription, Maintainer mirror.SourceAdapter
	process                                       *pgsource.Process
}

// Close closes the shared process.
func (b *PostgresBridgeSources) Close() error {
	b.process.Close()
	return nil
}

// NewPostgresBridgeSources builds the bridge's PostgreSQL sources. The
// streams carry the same LSN-derived commit ids for the same commit, which is
// what the bridge's barrier compares; unlike separate slots they can no
// longer disagree about which commits they have seen, only about how far each
// is drained.
func NewPostgresBridgeSources(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (*PostgresBridgeSources, error) {
	p, err := openPostgres(ctx, cfg, "aas_replica_bridge",
		[]string{PGStreamSubmodel, PGStreamAAS, PGStreamConceptDescription, PGStreamMaintainer}, logger, spans)
	if err != nil {
		return nil, err
	}
	b := &PostgresBridgeSources{process: p}
	for name, dst := range map[string]*mirror.SourceAdapter{
		PGStreamSubmodel: &b.Submodel, PGStreamAAS: &b.AAS,
		PGStreamConceptDescription: &b.ConceptDescription, PGStreamMaintainer: &b.Maintainer,
	} {
		if *dst, err = p.Source(name); err != nil {
			p.Close()
			return nil, err
		}
	}
	return b, nil
}

// NewPublisher constructs the Publisher selected by the configuration.
//
// Kafka, NATS and MQTT are wired. Encoding (json/json+blob)
// is passed through so the publisher can honor PAYLOAD_ENCODING. Sink-specific
// tuning (e.g. MQTT QoS via SINK_MQTT_QOS) is loaded by the sink itself, not
// threaded through this generic seam — same pattern as Kafka's Acks.
//
// No context: none of the underlying sink constructors are context-aware (they
// connect synchronously without cancellation), unlike NewSource.
func NewPublisher(cfg config.SinkConfig, enc config.Encoding, logger *slog.Logger) (mirror.Publisher, error) {
	return NewNamedPublisher("", cfg, enc, logger)
}

// NewNamedPublisher is NewPublisher for one named sink of a sink map
// (SINKS_FILE). The name goes into the MQTT client id, so two MQTT sinks of
// one process never connect with the same id. An empty name builds exactly
// what NewPublisher builds.
func NewNamedPublisher(name string, cfg config.SinkConfig, enc config.Encoding, logger *slog.Logger) (mirror.Publisher, error) {
	switch cfg.Type {
	case config.SinkKafka:
		maxBytes, err := kafka.LoadMaxMessageBytes()
		if err != nil {
			return nil, err
		}
		return kafka.New(kafka.Config{
			URL:             cfg.URL,
			Topic:           cfg.Topic,
			Encoding:        kafka.Encoding(enc),
			MaxMessageBytes: maxBytes,
			Logger:          logger,
		})
	case config.SinkNATS:
		return natssink.New(natssink.Config{
			URL:      cfg.URL,
			Subject:  cfg.Topic,
			Encoding: natssink.Encoding(enc),
			Logger:   logger,
		})
	case config.SinkMQTT:
		qos, err := mqttsink.LoadQoS()
		if err != nil {
			return nil, err
		}
		return mqttsink.New(mqttsink.Config{
			URL:      cfg.URL,
			Topic:    cfg.Topic,
			QoS:      qos,
			Encoding: mqttsink.Encoding(enc),
			Logger:   logger,
			ClientID: mqttClientID(name, time.Now()),
		})
	case config.SinkHTTP:
		timeout, err := httpsink.LoadTimeout()
		if err != nil {
			return nil, err
		}
		maxAttempts, err := httpsink.LoadMaxAttempts()
		if err != nil {
			return nil, err
		}
		return httpsink.New(httpsink.Config{
			URL:         cfg.URL,
			Encoding:    httpsink.Encoding(enc),
			Timeout:     timeout,
			MaxAttempts: maxAttempts,
			Logger:      logger,
		})
	default:
		return nil, fmt.Errorf("unknown sink backend %q", cfg.Type)
	}
}

// mqttClientID is the MQTT client id of a named sink: empty without a name,
// which keeps the MQTT sink's own per-process default, else the name plus the
// instant, unique per sink and per process.
func mqttClientID(name string, now time.Time) string {
	if name == "" {
		return ""
	}
	return fmt.Sprintf("aas-stream-adapter-%s-%d", name, now.UnixNano())
}

// NewCheckpointStore constructs the CheckpointStore selected by the
// configuration. The store lives in the sink's broker, so sink is passed for
// connection details. source is the checkpoint key (SourceAdapter.Name()) the
// store reads and writes.
//
// No context: none of the underlying checkpoint-store constructors are
// context-aware (they connect synchronously without cancellation), unlike
// NewSource.
func NewCheckpointStore(cfg config.CheckpointConfig, sink config.SinkConfig, source string, logger *slog.Logger) (mirror.CheckpointStore, error) {
	switch cfg.Type {
	case config.SinkKafka:
		return kafka.NewCheckpointStore(kafka.CheckpointConfig{
			URL:    sink.URL,  // checkpoint store lives in the sink's broker
			Topic:  cfg.Topic, // empty -> kafka.DefaultCheckpointTopic
			Source: source,
			Logger: logger,
		})
	case config.SinkNATS:
		return natssink.NewCheckpointStore(natssink.CheckpointConfig{
			URL:    sink.URL,
			Bucket: cfg.Topic, // empty → natssink.DefaultCheckpointBucket
			Source: source,
			Logger: logger,
		})
	case config.SinkMQTT:
		return mqttsink.NewCheckpointStore(mqttsink.CheckpointConfig{
			URL:         sink.URL,
			TopicPrefix: cfg.Topic, // empty → mqttsink.DefaultCheckpointTopicPrefix
			Source:      source,
			Logger:      logger,
		})
	default:
		return nil, fmt.Errorf("unknown checkpoint backend %q", cfg.Type)
	}
}

// CheckpointProvisioner is the optional interface a CheckpointStore implements
// when it can provision its own backing storage (e.g. create a compacted Kafka
// topic). The composition roots call EnsureTopic best-effort at startup.
type CheckpointProvisioner interface {
	EnsureTopic(context.Context) error
}

// PublisherProvisioner is the optional interface a Publisher implements when it
// can provision its own backing topic. The composition roots call EnsureTopic
// best-effort at startup to avoid the race where auto-creation is triggered but
// the first produce arrives before the leader is elected.
type PublisherProvisioner interface {
	EnsureTopic(context.Context) error
}

// StreamProvisioner is the optional interface a Publisher implements when it
// can provision its own JetStream stream at startup.
type StreamProvisioner interface {
	EnsureStream(context.Context) error
}

// Provision runs the best-effort provisioning hooks of the checkpoint store and
// publisher: explicit creation avoids relying on a broker's default,
// non-compacted auto-creation (checkpoint topic) and the race where the first
// produce arrives before an auto-created topic's leader is elected (event
// topic/stream). A failure warns rather than blocking startup — the components
// still work against pre-existing or auto-created storage.
//
// A composition root with several checkpoint stores sharing one publisher
// (e.g. cmd/bridge's submodel/AAS/ConceptDescription stores) should call
// ProvisionCheckpoint per store and ProvisionPublisher once, rather than this
// convenience wrapper — Provision always re-runs both, so calling it once per
// store would re-provision the shared publisher's topic/stream redundantly.
func Provision(ctx context.Context, store mirror.CheckpointStore, pub mirror.Publisher, logger *slog.Logger) {
	ProvisionCheckpoint(ctx, store, logger)
	ProvisionPublisher(ctx, pub, logger)
}

// ProvisionCheckpoint runs the checkpoint store's best-effort provisioning
// hook. See Provision.
func ProvisionCheckpoint(ctx context.Context, store mirror.CheckpointStore, logger *slog.Logger) {
	if p, ok := store.(CheckpointProvisioner); ok {
		if err := p.EnsureTopic(ctx); err != nil {
			logger.Warn("could not provision checkpoint topic; relying on broker auto-create", "error", err)
		}
	}
}

// ProvisionPublisher runs the publisher's best-effort provisioning hooks. See
// Provision.
func ProvisionPublisher(ctx context.Context, pub mirror.Publisher, logger *slog.Logger) {
	if p, ok := pub.(PublisherProvisioner); ok {
		if err := p.EnsureTopic(ctx); err != nil {
			logger.Warn("could not provision event topic; relying on broker auto-create", "error", err)
		}
	}
	if p, ok := pub.(StreamProvisioner); ok {
		if err := p.EnsureStream(ctx); err != nil {
			logger.Warn("could not provision event stream; stream may need to be created manually", "error", err)
		}
	}
}
