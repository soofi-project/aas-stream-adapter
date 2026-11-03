package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"golang.org/x/sync/errgroup"

	checkpointfile "github.com/soofi-project/aas-stream-adapter/internal/checkpoint/file"
	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/route"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	mongocdc "github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
	mongoscanner "github.com/soofi-project/aas-stream-adapter/internal/source/mongo/scanner"
	mongoSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
	pgAAS "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/aas"
	pgcdc "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	pgCD "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/conceptdescription"
	pgscanner "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/scanner"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// defaultIndexCheckpointPath is where the route index maintainer persists its
// change-stream position when INDEX_CHECKPOINT_PATH is not set. The path must
// live on storage that survives restarts for the persisted position to widen
// the replay window; the index itself is always rebuilt by a fresh scan.
const defaultIndexCheckpointPath = "data/route-index-checkpoint"

// loadIndexCheckpointPath reads INDEX_CHECKPOINT_PATH, falling back to
// defaultIndexCheckpointPath when unset or blank.
func loadIndexCheckpointPath() string {
	if p := strings.TrimSpace(os.Getenv("INDEX_CHECKPOINT_PATH")); p != "" {
		return p
	}
	return defaultIndexCheckpointPath
}

// loadBarrierTimeout reads ROUTE_INDEX_BARRIER_TIMEOUT (whole seconds).
// Zero (unset, blank, or invalid) lets route.BasicEventElementRouter apply
// its own default rather than duplicating that constant here.
func loadBarrierTimeout(logger *slog.Logger) time.Duration {
	raw := strings.TrimSpace(os.Getenv("ROUTE_INDEX_BARRIER_TIMEOUT"))
	if raw == "" {
		return 0
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		logger.Warn("bridge: ignoring invalid ROUTE_INDEX_BARRIER_TIMEOUT, using default", "value", raw)
		return 0
	}
	return time.Duration(secs) * time.Second
}

// loadDeleteBarrierTimeout reads ROUTE_INDEX_DELETE_BARRIER_TIMEOUT (whole
// seconds). Zero (unset, blank, or invalid) lets route.Maintainer apply its
// own default rather than duplicating that constant here — kept as its own
// env var, independent of ROUTE_INDEX_BARRIER_TIMEOUT, so the two directions
// of the Maintainer/Pipeline race can be tuned separately.
func loadDeleteBarrierTimeout(logger *slog.Logger) time.Duration {
	raw := strings.TrimSpace(os.Getenv("ROUTE_INDEX_DELETE_BARRIER_TIMEOUT"))
	if raw == "" {
		return 0
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		logger.Warn("bridge: ignoring invalid ROUTE_INDEX_DELETE_BARRIER_TIMEOUT, using default", "value", raw)
		return 0
	}
	return time.Duration(secs) * time.Second
}

// commitIDComparator selects the CompareCommitID function matching the
// commit ID format the configured source's CDC layer produces (see
// mongo/cdc.CommitIDFromClusterTime, postgres/cdc.CommitIDFromLSN — neither
// format is lexically sortable, so the right comparator must be picked per
// backend rather than compared as plain strings).
func commitIDComparator(sourceType config.SourceType) (func(a, b string) int, error) {
	switch sourceType {
	case config.SourceMongoDB:
		return mongocdc.CompareCommitID, nil
	case config.SourcePostgreSQL:
		return pgcdc.CompareCommitID, nil
	default:
		return nil, fmt.Errorf("bridge: unsupported SOURCE_TYPE %q for commit ID comparison", sourceType)
	}
}

// bridgeCheckpointName derives the checkpoint-store key the bridge uses for
// one of its pipelines from the underlying SourceAdapter's plain name,
// keeping the bridge's checkpoint namespace disjoint from cmd/adapter's (see
// the comment at the call sites in run()).
func bridgeCheckpointName(sourceName string) string {
	return sourceName + "-bridge"
}

// buildAasSource builds the bridge's second, concurrent pipeline source: the
// AAS-level change stream that serves AAS-kind registrations (ObservedKind
// AssetAdministrationShell). The MongoDB path goes through the shared wiring
// with Entity forced to aas; PostgreSQL gets its own "_bridge"-suffixed
// slot/publication so a separately-deployed cmd/adapter instance watching the
// same tables does not collide on the default replication slot — the same
// asymmetry as the submodel pipeline source in run().
func buildAasSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SourcePostgreSQL:
		source, err := pgAAS.New(ctx, pgAAS.Config{
			URI:             cfg.URI,
			SlotName:        pgAAS.DefaultSlotName + "_bridge",
			PublicationName: pgAAS.DefaultPublicationName + "_bridge",
			Logger:          logger,
		})
		if err != nil {
			return nil, fmt.Errorf("build aas source: %w", err)
		}
		return source, nil
	default:
		aasCfg := cfg
		aasCfg.Entity = config.EntityAAS
		source, err := wiring.NewSource(ctx, aasCfg, logger, spans)
		if err != nil {
			return nil, fmt.Errorf("build aas source: %w", err)
		}
		return source, nil
	}
}

// buildConceptDescriptionSource builds the bridge's third, concurrent
// pipeline source: the ConceptDescription-level change stream that serves
// ConceptDescription-kind registrations (ObservedKind "ConceptDescription").
// Mirrors buildAasSource exactly: the MongoDB path goes through the shared
// wiring with Entity forced to conceptdescription, PostgreSQL gets its own
// "_bridge"-suffixed slot/publication so a separately-deployed cmd/adapter
// instance watching the same table does not collide on the default
// replication slot.
func buildConceptDescriptionSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger, spans measure.Recorder) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SourcePostgreSQL:
		source, err := pgCD.New(ctx, pgCD.Config{
			URI:             cfg.URI,
			SlotName:        pgCD.DefaultSlotName + "_bridge",
			PublicationName: pgCD.DefaultPublicationName + "_bridge",
			Logger:          logger,
		})
		if err != nil {
			return nil, fmt.Errorf("build conceptdescription source: %w", err)
		}
		return source, nil
	default:
		cdCfg := cfg
		cdCfg.Entity = config.EntityConceptDescription
		source, err := wiring.NewSource(ctx, cdCfg, logger, spans)
		if err != nil {
			return nil, fmt.Errorf("build conceptdescription source: %w", err)
		}
		return source, nil
	}
}

// validateBridgeConfig checks the constraints the bridge adds on top of the
// shared configuration: only the constellation the BasicEventElement routing
// tier supports so far is accepted, everything else fails fast at startup.
func validateBridgeConfig(cfg *config.Config) error {
	// The maintainer's scan-then-stream startup needs a scanner whose resume
	// token seeds the source's change stream; both MongoDB and PostgreSQL
	// scanners support this.
	if cfg.Source.Type != config.SourceMongoDB && cfg.Source.Type != config.SourcePostgreSQL {
		return fmt.Errorf("bridge: SOURCE_TYPE %q is not supported yet (mongodb or postgresql)", cfg.Source.Type)
	}
	// The bridge wires its AAS-kind and ConceptDescription-kind pipelines
	// independently via buildAasSource/buildConceptDescriptionSource, not
	// through SOURCE_ENTITY, so SOURCE_ENTITY itself must still stay
	// submodel-only.
	if cfg.Source.Entity != config.EntitySubmodel {
		return fmt.Errorf("bridge: SOURCE_ENTITY must be submodel (got %q) — BasicEventElement routing only applies to submodel events", cfg.Source.Entity)
	}
	// The bridge runs the durable, checkpointed mirror pipeline with a routing
	// policy; the HTTP sink is a fire-and-forget eventing transport without a
	// checkpoint store and without per-message topic addressing.
	if cfg.Sink.Type == config.SinkHTTP {
		return fmt.Errorf("bridge: SINK_TYPE http is not supported (the bridge needs a broker sink with checkpoints and topic addressing)")
	}
	return nil
}

// run is the composition root of the bridge: it builds the route index
// maintainer (scanner + dedicated submodel change stream + file checkpoint)
// and the routing pipelines — a submodel source, a second, concurrent AAS
// source (for AAS-level observations, ObservedKind AssetAdministrationShell),
// and a third, concurrent ConceptDescription source (for ConceptDescription-
// level observations, ObservedKind ConceptDescription) — all sharing the
// route Index, the publisher, and the broker checkpoint stores — starts the
// maintainer, waits until the index is built, then drives the pipelines
// until ctx is cancelled or any component fails.
//
// It returns the first construction or runtime error so main can exit non-zero
// and let the orchestrator restart the process: the pipeline resumes from its
// broker checkpoint, the maintainer rescans and rebuilds the index.
func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	if err := validateBridgeConfig(cfg); err != nil {
		return err
	}

	// Pipeline source: the change stream whose events are routed and
	// published. For PostgreSQL, this and the maintainer source (below) both
	// run pgSubmodel.New in this same process, AND a separately-deployed
	// cmd/adapter instance for the same submodel entity may be running
	// against the same database (the bridge and adapter compose overlays are
	// documented as deployable together, see
	// docker-compose.bridge.postgres-nats.yml). All three would collide on
	// PostgreSQL's default replication slot if left unset, so the pipeline
	// source gets its own distinct suffix here, parallel to the maintainer's
	// "_maintainer" suffix — internal wiring, no new env var.
	var source mirror.SourceAdapter
	var err error
	spans, stopSpans := wiring.NewSpanRecorder(*cfg, logger)
	defer stopSpans()
	switch cfg.Source.Type {
	case config.SourcePostgreSQL:
		source, err = pgSubmodel.New(ctx, pgSubmodel.Config{
			URI:             cfg.Source.URI,
			SlotName:        pgSubmodel.DefaultSlotName + "_bridge",
			PublicationName: pgSubmodel.DefaultPublicationName + "_bridge",
			IndexDir:        cfg.Source.IdentityIndexDir,
			Logger:          logger,
			Metrics:         spans,
		})
	default:
		source, err = wiring.NewSource(ctx, cfg.Source, logger, spans)
	}
	if err != nil {
		return fmt.Errorf("build source: %w", err)
	}
	if c, ok := source.(io.Closer); ok {
		defer c.Close()
	}

	// AAS pipeline source: a second, concurrent change stream for AAS-level
	// observations (ObservedKind AssetAdministrationShell), routed through the
	// same router/index as the submodel pipeline. SOURCE_ENTITY stays
	// submodel-only — this source is additive, not a repurposing of that
	// config.
	aasSource, err := buildAasSource(ctx, cfg.Source, logger, spans)
	if err != nil {
		return err
	}
	if c, ok := aasSource.(io.Closer); ok {
		defer c.Close()
	}

	// ConceptDescription pipeline source: a third, concurrent change stream
	// for ConceptDescription-level observations (ObservedKind
	// ConceptDescription), routed through the same router/index as the other
	// two pipelines. SOURCE_ENTITY stays submodel-only — this source is
	// additive, not a repurposing of that config.
	cdSource, err := buildConceptDescriptionSource(ctx, cfg.Source, logger, spans)
	if err != nil {
		return err
	}
	if c, ok := cdSource.(io.Closer); ok {
		defer c.Close()
	}

	// Maintainer source: a second, independent consumer of the same submodel
	// change stream that keeps the index current. It has its own checkpoint
	// (file-based) and its own stream position, so it must not share the
	// pipeline's adapter instance (Start is one-shot per adapter). It runs in
	// whole-entity mode: Index.Apply re-extracts registrations from the full
	// submodel, so differential SME events would leave the index stale.
	maintSource, err := wiring.NewWholeEntitySubmodelSource(ctx, cfg.Source, logger, nil)
	if err != nil {
		return fmt.Errorf("build maintainer source: %w", err)
	}
	if c, ok := maintSource.(io.Closer); ok {
		defer c.Close()
	}

	var beeScanner scanner.BasicEventElementScanner
	switch cfg.Source.Type {
	case config.SourceMongoDB:
		beeScanner, err = mongoscanner.New(ctx, mongoscanner.Config{
			URI:            cfg.Source.URI,
			DatabaseName:   cfg.Source.Database,
			CollectionName: cfg.Source.CollectionFor(config.EntitySubmodel),
			Logger:         logger,
		})
	case config.SourcePostgreSQL:
		beeScanner, err = pgscanner.New(ctx, pgscanner.Config{
			URI:    cfg.Source.URI,
			Logger: logger,
		})
	default:
		err = fmt.Errorf("bridge: unsupported SOURCE_TYPE %q for BasicEventElement scanning", cfg.Source.Type)
	}
	if err != nil {
		return fmt.Errorf("build scanner: %w", err)
	}
	// beeScanner holds its own one-off connection (mongoScanner's client,
	// postgresScanner's pool), same as maintSource/aasSource/cdSource above.
	if c, ok := beeScanner.(io.Closer); ok {
		defer c.Close()
	}

	indexCheckpointPath := loadIndexCheckpointPath()
	indexStore, err := checkpointfile.New(indexCheckpointPath)
	if err != nil {
		return fmt.Errorf("build index checkpoint store: %w", err)
	}

	// Two watermarks close the two directions of the Maintainer/Pipeline
	// race: the Maintainer and the Pipeline are independent, unsynchronized
	// consumers of the same change stream, one keeping the route Index
	// current and the other looking it up to publish.
	//
	// applied closes the create/update direction: the Maintainer advances it
	// with every commit it applies to the Index, and the Pipeline's router
	// (Barrier) blocks a SmCreated/SmUpdated event on it having passed that
	// event's commit before routing, instead of racing an unsynchronized
	// Index lookup for registrations that might not exist yet.
	//
	// routed closes the mirror-image delete direction: the Pipeline advances
	// it (via ConfirmRouted, Router.Routed) once it has actually routed a
	// commit, and the Maintainer (PipelineRouted) defers a SmDeleted event's
	// Index.RemoveSubmodel until it has passed that commit — otherwise the
	// Maintainer could remove the registrations before the Pipeline routes
	// the same delete, and the delete would find zero registrations and be
	// silently, permanently dropped.
	compareCommitID, err := commitIDComparator(cfg.Source.Type)
	if err != nil {
		return err
	}
	applied := route.NewWatermark(compareCommitID)
	routed := route.NewWatermark(compareCommitID)
	barrierTimeout := loadBarrierTimeout(logger)
	deleteBarrierTimeout := loadDeleteBarrierTimeout(logger)

	// Cross-submodel cache seed reader: a dedicated connection, one more
	// instance of the "each purpose gets its own connection" pattern already
	// used above for maintSource/beeScanner/aasSource. Fetches a target
	// submodel's current document on demand when a newly (re-)registered
	// BasicEventElement observes a target the observed-subtree Cache has no
	// entry for yet.
	//
	// Both the cache and its seed-reader connection are opt-in
	// (EVENT_PERSPECTIVE_CACHE), and only meaningful under the observable
	// perspective in the first place: route.Maintainer and
	// route.BasicEventElementRouter are nil-safe on Cache/SeedReader, so
	// leaving them nil here skips the memory footprint and barrier-wait
	// latency the cache trades in for, without touching internal/route.
	var observedCache *route.ObservedCache
	var seedReaderFn func(ctx context.Context, submodelID string) (aastypes.ISubmodel, error)
	if cfg.Perspective == config.PerspectiveObservable && cfg.ObservedCache == config.ObservedCacheOn {
		observedCache = route.NewObservedCache()

		var seedReader interface {
			Read(ctx context.Context, submodelID string) (aastypes.ISubmodel, error)
			io.Closer
		}
		switch cfg.Source.Type {
		case config.SourceMongoDB:
			seedReader, err = mongoSubmodel.NewSeedReader(ctx, mongoSubmodel.Config{
				URI:            cfg.Source.URI,
				DatabaseName:   cfg.Source.Database,
				CollectionName: cfg.Source.CollectionFor(config.EntitySubmodel),
				Logger:         logger,
			})
		case config.SourcePostgreSQL:
			seedReader, err = pgSubmodel.NewSeedReader(ctx, cfg.Source.URI)
		default:
			err = fmt.Errorf("bridge: unsupported SOURCE_TYPE %q for cross-submodel seed reads", cfg.Source.Type)
		}
		if err != nil {
			return fmt.Errorf("build seed reader: %w", err)
		}
		defer seedReader.Close()
		seedReaderFn = seedReader.Read
	}

	index := route.NewIndex()
	maintainer, err := route.NewMaintainer(route.MaintainerConfig{
		Scanner:              beeScanner,
		Source:               maintSource,
		Store:                indexStore,
		Index:                index,
		Cache:                observedCache,
		SeedReader:           seedReaderFn,
		Applied:              applied,
		PipelineRouted:       routed,
		DeleteBarrierTimeout: deleteBarrierTimeout,
		Logger:               logger,
	})
	if err != nil {
		return fmt.Errorf("build maintainer: %w", err)
	}

	publisher, err := wiring.NewPublisher(cfg.Sink, cfg.Encoding, logger)
	if err != nil {
		return fmt.Errorf("build publisher: %w", err)
	}
	defer publisher.Close()

	// Routed destinations (BasicEventElement messageTopics) are dynamic, so
	// per-destination provisioning happens lazily on first publish rather than
	// at startup (see provisioningPublisher).
	pipelinePublisher := wrapPublisher(publisher, logger)

	// Checkpoint store keys are the bare source name (e.g. "postgresql-
	// submodel-repo"), which a separately-deployed cmd/adapter instance for
	// the same backend/entity would also use — unlike the replication slot
	// above, this key collision isn't scoped to PostgreSQL, since the
	// checkpoint store lives in the sink broker regardless of source type.
	// bridgeCheckpointName gives the bridge's own namespace, parallel to the
	// "_bridge" slot suffix, so the bridge and a same-entity adapter never
	// share a checkpoint record.
	store, err := wiring.NewCheckpointStore(cfg.Checkpoint, cfg.Sink, bridgeCheckpointName(source.Name()), logger)
	if err != nil {
		return fmt.Errorf("build checkpoint store: %w", err)
	}
	defer store.Close()

	aasStore, err := wiring.NewCheckpointStore(cfg.Checkpoint, cfg.Sink, bridgeCheckpointName(aasSource.Name()), logger)
	if err != nil {
		return fmt.Errorf("build aas checkpoint store: %w", err)
	}
	defer aasStore.Close()

	cdStore, err := wiring.NewCheckpointStore(cfg.Checkpoint, cfg.Sink, bridgeCheckpointName(cdSource.Name()), logger)
	if err != nil {
		return fmt.Errorf("build conceptdescription checkpoint store: %w", err)
	}
	defer cdStore.Close()

	// The publisher is shared by all three pipelines, so it is provisioned once
	// here; each checkpoint store gets its own provisioning call.
	wiring.ProvisionPublisher(ctx, publisher, logger)
	wiring.ProvisionCheckpoint(ctx, store, logger)
	wiring.ProvisionCheckpoint(ctx, aasStore, logger)
	wiring.ProvisionCheckpoint(ctx, cdStore, logger)

	logger.Info("bridge starting",
		"source", source.Name(),
		"sink", publisher.Name(),
		"source_type", string(cfg.Source.Type),
		"source_entity", string(cfg.Source.Entity),
		"sink_type", string(cfg.Sink.Type),
		"encoding", string(cfg.Encoding),
		"perspective", string(cfg.Perspective),
		"observed_cache", string(cfg.ObservedCache),
		"index_checkpoint_path", indexCheckpointPath,
	)

	router := &route.BasicEventElementRouter{
		Index:          index,
		Cache:          observedCache,
		Log:            logger,
		Perspective:    route.Perspective(cfg.Perspective),
		Barrier:        applied,
		BarrierTimeout: barrierTimeout,
		Routed:         routed,
	}
	// Second and third routers for the AAS and ConceptDescription pipelines,
	// sharing the same Index but with independent barrierTimedOut / cache /
	// counters: the three pipelines run concurrently and must not steal each
	// other's barrier timeout flag (Await→Route pairing is per-pipeline,
	// sequential within each mirror.Run goroutine). Neither router caches SME
	// snapshots, but we wire eviction for all three so the Index callback
	// stays complete. Neither gets the observed-subtree Cache either:
	// emitObservable filters out every AAS-kind/ConceptDescription-kind (and
	// malformed) registration via unroutableObservedKind before
	// translateObservable/Cache.Get is ever reached, so those kinds never
	// become a cache read. Nor do they get Routed: PipelineRouted/ConfirmRouted
	// only matters for SmDeleted commits (the Maintainer/Pipeline delete race
	// documented at the routed watermark above), which only the submodel
	// pipeline ever emits — leaving Routed nil here is a documented no-op
	// (BasicEventElementRouter.ConfirmRouted), not a missed wiring.
	aasRouter := &route.BasicEventElementRouter{
		Index:          index,
		Log:            logger,
		Perspective:    route.Perspective(cfg.Perspective),
		Barrier:        applied,
		BarrierTimeout: barrierTimeout,
	}
	cdRouter := &route.BasicEventElementRouter{
		Index:          index,
		Log:            logger,
		Perspective:    route.Perspective(cfg.Perspective),
		Barrier:        applied,
		BarrierTimeout: barrierTimeout,
	}
	// Evict a submodel's SME-expansion snapshot once its last
	// BasicEventElement registration disappears. Wired before the
	// maintainer starts mutating the index.
	index.SetOnSubmodelEmptied(func(id string) {
		router.EvictSubmodelSnapshot(id)
		aasRouter.EvictSubmodelSnapshot(id)
		cdRouter.EvictSubmodelSnapshot(id)
	})

	// Maintainer and pipeline share one errgroup: if either fails, gctx is
	// cancelled and the other drains, so the process exits as a unit and the
	// orchestrator restarts both together.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := maintainer.Run(gctx); err != nil {
			return fmt.Errorf("index maintainer: %w", err)
		}
		return nil
	})

	// Routing before the index is built would silently drop every event, so
	// the pipeline only starts once the scan-built index is live.
	select {
	case <-maintainer.Ready():
	case <-gctx.Done():
		err := g.Wait()
		if ctx.Err() != nil {
			// Root-context cancellation (SIGINT/SIGTERM during the initial
			// scan) is a normal shutdown, not a failure.
			logger.Info("bridge stopped during startup")
			return nil
		}
		// Not logged here: main logs every non-nil error returned from run.
		return fmt.Errorf("bridge stopped before index was ready: %w", err)
	}
	logger.Info("route index ready", "registrations", index.Size())

	g.Go(func() error {
		if err := mirror.Run(gctx, source, router, pipelinePublisher, store, spans); err != nil {
			return fmt.Errorf("submodel pipeline: %w", err)
		}
		return nil
	})
	// All three pipelines start strictly after the blocking
	// <-maintainer.Ready() above, so AAS and ConceptDescription events never
	// race the initial index build either.
	g.Go(func() error {
		if err := mirror.Run(gctx, aasSource, aasRouter, pipelinePublisher, aasStore, spans); err != nil {
			return fmt.Errorf("aas pipeline: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		if err := mirror.Run(gctx, cdSource, cdRouter, pipelinePublisher, cdStore, spans); err != nil {
			return fmt.Errorf("conceptdescription pipeline: %w", err)
		}
		return nil
	})

	err = g.Wait()
	if err != nil && !(ctx.Err() != nil && errors.Is(err, context.Canceled)) {
		// Not logged here: main logs every non-nil error returned from run.
		// Wrapped (like the pre-ready branch above) so main's log distinguishes
		// a steady-state failure from one during index construction.
		return fmt.Errorf("bridge stopped with error: %w", err)
	}
	logger.Info("bridge stopped cleanly")
	return nil
}
