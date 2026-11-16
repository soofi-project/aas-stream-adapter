package submodel

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/identity"
)

const DefaultSlotName = "aas_stream_adapter_submodel"
const DefaultPublicationName = "aas_stream_adapter_submodel_pub"

var monitoredTables = []string{
	"submodel", "submodel_payload", "submodel_semantic_id_reference",
	"submodel_element",
	"property_element", "multilanguage_property_value", "range_element",
	"file_element", "blob_element", "reference_element", "relationship_element",
	"annotated_relationship_element", "entity_element", "operation_element",
	"basic_event_element", "submodel_element_list",
	"submodel_element_payload",
	"submodel_element_semantic_id_reference", "submodel_element_semantic_id_reference_key",
}

// smeIDColumn maps each monitored SubmodelElement-family table to the column
// that carries the owning submodel_element.id. Most detail tables share their
// PK with submodel_element.id directly; multilanguage_property_value and
// submodel_element_payload reference it via a separate submodel_element_id FK
// column, and submodel_element_semantic_id_reference_key via reference_id
// (which equals submodel_element_semantic_id_reference.id, i.e. the same id
// transitively).
var smeIDColumn = map[string]string{
	"submodel_element":                           "id",
	"property_element":                           "id",
	"range_element":                              "id",
	"file_element":                               "id",
	"blob_element":                               "id",
	"reference_element":                          "id",
	"relationship_element":                       "id",
	"annotated_relationship_element":             "id",
	"entity_element":                             "id",
	"operation_element":                          "id",
	"basic_event_element":                        "id",
	"submodel_element_list":                      "id",
	"submodel_element_semantic_id_reference":     "id",
	"multilanguage_property_value":               "submodel_element_id",
	"submodel_element_payload":                   "submodel_element_id",
	"submodel_element_semantic_id_reference_key": "reference_id",
}

const SourceName = "postgresql-submodel-repo"

// replicaIdentityFullTables are the tables whose DELETE tuples must be
// self-describing (REPLICA IDENTITY FULL): submodel so a delete carries the
// business identifier (no restart-unsafe surrogate→id cache); submodel_element
// so an element delete carries submodel_id/root_sme_id/idshort_path (no
// id→owner cache needed); and multilanguage_property_value so a value reset to
// an empty list (bare DELETE, own-PK-only under the default identity) can be
// resolved to its element.
var replicaIdentityFullTables = []string{"submodel", "submodel_element", "multilanguage_property_value"}

type Adapter struct {
	// Notifier implements mirror.ReadyNotifier; Start signals it once the source
	// is observing changes.
	ready.Notifier

	streamer    *cdc.WalStreamer
	slotName    string
	publication string
	log         *slog.Logger

	// index is the adapter's own surrogate→identity mapping, seeded from a
	// scan and maintained from the WAL (see stageIndex). It answers as of the
	// transaction being processed, which is the whole reason it exists: a live
	// query answers as of now, and now is a different database than the one the
	// event was committed against.
	//
	// Nil only in unit tests that construct an Adapter directly; every path
	// that reads it degrades to the live query rather than panicking.
	index *identity.Store

	// pending holds the transactions that have been emitted but whose event
	// checkpoint is not yet durable. They are readable like index entries and
	// written to index only on ConfirmCheckpoint, which is what keeps the index
	// from running ahead of the position a restart resumes from. See pending.go.
	pending pendingIndex

	// flushErr latches the first failure to write staged transactions to the
	// index, and stopStream ends the WAL stream when that happens.
	//
	// ConfirmCheckpoint cannot report an error to the pipeline, and letting the
	// next transaction carry it out is not enough: the realistic failures (a
	// full disk, a bbolt error) are persistent, and on an idle stream there is
	// no next transaction. The process would look healthy while flushing
	// nothing, acknowledging nothing to Postgres and accumulating WAL, so the
	// stream is cancelled outright — a replay is cheap, an index quietly
	// drifting away from the log is not.
	flushErr   atomic.Pointer[error]
	stopStream atomic.Pointer[context.CancelFunc]

	// indexMisses counts identity lookups the index could not answer and that
	// fell back to a live query. A miss is a symptom, not an operating mode —
	// falling back silently would hide exactly the defect the index removes —
	// so each one warns and Close reports the total. There is no metrics
	// infrastructure in this repo; a counter with an accessor is the whole
	// mechanism.
	indexMisses atomic.Int64

	// queryOwner, queryIdent, readElement and readFullSubmodel are the live DB
	// lookups element resolution and event construction need; New wires them
	// to the reconstruct.go queries, tests stub them.
	queryOwner       func(ctx context.Context, smeID string) (smID, rootID string, err error)
	queryIdent       func(ctx context.Context, surrogateID string) (string, error)
	readElement      func(ctx context.Context, rootID string, overlay *walOverlay) (aastypes.ISubmodelElement, error)
	readFullSubmodel func(ctx context.Context, smID string, overlay *walOverlay) (aastypes.ISubmodel, error)

	// wholeEntity, when true, makes handleElementChanges emit one whole-entity
	// SmUpdated per distinct submodel touched by a transaction instead of
	// per-root SmeCreated/SmeUpdated/SmeDeleted events. See
	// Config.WholeEntityEvents.
	wholeEntity bool

	// metrics records per-transaction timing spans when the configuration
	// enabled them; nil keeps the handlers free of timestamp bookkeeping.
	metrics measure.Recorder
}

type Config struct {
	URI             string
	ReplURI         string
	QueryURI        string
	SlotName        string
	PublicationName string
	Logger          *slog.Logger
	// IndexDir is the directory the identity index file is created in.
	// Required — the default belongs to configuration loading
	// (config.DefaultIdentityIndexDir), not here, so a composition root that
	// forgets it fails at startup instead of writing the index somewhere
	// nobody mounted. The file itself is named after the replication slot, so
	// several instances sharing a directory do not contend for bbolt's
	// exclusive file lock.
	IndexDir string
	// DisableIndex makes New skip opening the identity index, leaving every
	// identity lookup to the live query against current database state. That
	// query answers as of now rather than as of the commit being decoded, so
	// events for changes committed before a rename carry the new path, and
	// changes to an element the database has since dropped resolve to nothing
	// and are discarded.
	//
	// Same role as the MongoDB source's DisablePreImages, and named after it:
	// both switch off the capture mechanism that lets the source describe a
	// change the way it was at commit time, and both exist so the write-path
	// evaluation can measure what the mechanism is worth by running the same
	// workload without it. Not an operating mode.
	DisableIndex bool
	// WholeEntityEvents makes handleElementChanges emit whole-submodel
	// SmUpdated events (one per distinct submodel touched by a transaction)
	// instead of the default element-granular SmeCreated/SmeUpdated/
	// SmeDeleted events. BaSyx Go almost never touches the `submodel` row for
	// an element-only write, so
	// consumers that need the full submodel on every change — e.g. the
	// bridge's route index, which re-extracts BasicEventElement
	// registrations from the whole submodel — set this; the event pipelines
	// leave it false.
	WholeEntityEvents bool
	// Metrics receives per-transaction timing spans (receive, reconstruct,
	// handoff) when set; nil (the default) records nothing and keeps the hot
	// path unchanged. The composition root derives it from EVENT_METRICS.
	Metrics measure.Recorder
}

func New(ctx context.Context, cfg Config) (*Adapter, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	replURI := cfg.ReplURI
	if replURI == "" {
		// Derived, not cfg.URI verbatim: the replication and query protocols
		// are mutually exclusive on one connection, so a configured URI can
		// only be the query DSN. See cdc.ReplicationURI.
		replURI = cdc.ReplicationURI(cfg.URI)
	}
	queryURI := cfg.QueryURI
	if queryURI == "" {
		queryURI = cfg.URI
	}

	slotName := cfg.SlotName
	if slotName == "" {
		slotName = DefaultSlotName
	}
	pubName := cfg.PublicationName
	if pubName == "" {
		pubName = DefaultPublicationName
	}

	streamer, err := cdc.NewWalStreamer(ctx, cdc.WalStreamerConfig{
		ReplURI:     replURI,
		QueryURI:    queryURI,
		SlotName:    slotName,
		Publication: pubName,
		Tables:      monitoredTables,
		Logger:      logger,
	})
	if err != nil {
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	// Before anything is created in the database: the mapping below decodes
	// BaSyx Go's normalised tables directly, and a schema it was not verified
	// against fails silently rather than loudly. See cdc.VerifySchemaVersion.
	if err := streamer.VerifySchemaVersion(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	if err := streamer.CreatePublication(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	if err := streamer.EnsureReplicaIdentityFull(ctx, replicaIdentityFullTables...); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	if err := streamer.CreateSlot(ctx); err != nil {
		// Publication is undone (a slot can't consume it), but REPLICA
		// IDENTITY FULL is intentionally left in place: it is idempotent and
		// wanted across restarts, so a later New re-applies it cheaply (the
		// relreplident pre-check skips the ALTER).
		_ = streamer.DropPublication(ctx)
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	// After CreateSlot, because the seed decision compares the index against
	// the slot's restart position and a slot that does not exist yet has none.
	var index *identity.Store
	if cfg.DisableIndex {
		// Once, at startup, rather than per lookup: the per-lookup miss log is
		// already there (noteIndexMiss) and would fire on every single event,
		// which is how a warning stops being read. What matters is that the
		// process is running degraded at all.
		logger.Warn("identity index disabled: element identity is resolved by live query against current state, "+
			"so events for changes committed before a rename carry the new path and changes to since-deleted "+
			"elements are dropped — measurement mode, not an operating mode",
			"slot", slotName)
	} else {
		index, err = openIndex(ctx, streamer, cfg.IndexDir, slotName, logger)
		if err != nil {
			// Slot and publication are left standing, exactly as Close leaves them:
			// the slot is what retains WAL, and dropping it here would discard every
			// change made while a restart fixes whatever went wrong with the index.
			streamer.Close()
			return nil, fmt.Errorf("postgres/submodel: %w", err)
		}
	}

	a := &Adapter{
		streamer:    streamer,
		slotName:    slotName,
		publication: pubName,
		index:       index,
		log:         logger,
		wholeEntity: cfg.WholeEntityEvents,
		metrics:     cfg.Metrics,
	}
	a.queryOwner = func(ctx context.Context, smeID string) (string, string, error) {
		return querySMEOwner(ctx, streamer.QueryPool(), smeID)
	}
	a.queryIdent = func(ctx context.Context, surrogateID string) (string, error) {
		return querySubmodelIdentifier(ctx, streamer.QueryPool(), surrogateID)
	}
	a.readElement = func(ctx context.Context, rootID string, overlay *walOverlay) (aastypes.ISubmodelElement, error) {
		return readSubmodelElement(ctx, streamer.QueryPool(), rootID, overlay)
	}
	a.readFullSubmodel = func(ctx context.Context, smID string, overlay *walOverlay) (aastypes.ISubmodel, error) {
		return readFullSubmodel(ctx, streamer.QueryPool(), smID, overlay)
	}
	return a, nil
}

var (
	_ mirror.SourceAdapter       = (*Adapter)(nil)
	_ mirror.CheckpointConfirmer = (*Adapter)(nil)
)

func (a *Adapter) Name() string { return SourceName }

func (a *Adapter) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	startLSN := cdc.LSNFromCheckpoint(from)
	if err := a.reconcileIndex(ctx, startLSN); err != nil {
		return nil, err
	}
	// The slot exists (created in New) and the identity index is open and
	// reconciled: every change from here on is observed and resolvable.
	a.Signal()
	// The derived context is what a failed index write cancels; the caller's own
	// cancellation still propagates through it.
	streamCtx, cancel := context.WithCancel(ctx)
	a.stopStream.Store(&cancel)
	ch := make(chan mirror.StreamItem)
	go func() {
		defer cancel()
		a.streamLoop(streamCtx, startLSN, ch)
	}()
	return ch, nil
}

func (a *Adapter) streamLoop(ctx context.Context, startLSN pglogrepl.LSN, ch chan<- mirror.StreamItem) {
	defer close(ch)

	// lastSent tracks the checkpoint LSN attached to the most recently emitted
	// StreamItem — the commit's own LSN, except for the non-final items of a
	// multi-event commit, which carry the previous checkpoint instead. That is
	// the only thing it is still for; durability is reported by
	// ConfirmCheckpoint, not inferred from the next item.
	lastSent := startLSN
	handler := func(tg cdc.TxGroup) error {
		return a.handleTransaction(ctx, tg, ch, &lastSent)
	}
	if err := a.streamer.Stream(ctx, startLSN, handler); err != nil {
		if ctx.Err() == nil {
			a.log.Error("postgres/submodel: WAL stream terminated", "error", err)
		}
	}
}

// handleTransaction emits one source transaction's events and then stages that
// same transaction's identity updates.
//
// The two steps are in this order and at this level on purpose. Emitting first
// keeps the index answering as of the transaction being resolved, which is the
// property the whole index exists for (see stageIndex). Doing it here rather
// than inside the resolution rules them both out of being missed: the branch
// below hands element-only transactions to handleElementChanges, so a hook
// placed there would skip every transaction that writes the submodel row —
// exactly the inserts and deletes that fill the submodel bucket.
//
// A failed index write aborts the stream, like a failed read-back does. The
// commit then replays from the last durable checkpoint (at-least-once), which
// is cheap; an index quietly drifting away from the log is not. The write now
// happens on the confirmation path, which cannot return an error, so a failure
// there cancels the stream context and is latched — checked here so a
// transaction already in flight when that happened does not slip through.
func (a *Adapter) handleTransaction(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	if err := a.flushFailure(); err != nil {
		return err
	}
	if a.metrics != nil && !tg.ReceivedAt.IsZero() {
		// receive: transaction read off the replication stream → reconstruction
		// starts. Both ends are observed instants — the streamer stamps the
		// first when the commit message closes the group, this handler the
		// second — so a small value here is a measurement, not a definition.
		// A TxGroup without a receipt stamp (hand-built in a test) records
		// nothing rather than a fabricated zero.
		a.recordSpan(measure.SpanReceive, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), tg.ReceivedAt, time.Now())
	}
	if err := a.emitTransaction(ctx, tg, ch, lastSent); err != nil {
		return err
	}
	return a.stageIndex(tg)
}

// ConfirmCheckpoint implements mirror.CheckpointConfirmer: the pipeline has
// durably stored cp, so everything staged up to it may now reach the index and
// Postgres may release the WAL behind it.
//
// Both follow from the same fact and are therefore done together. The order is
// not arbitrary either: a failed flush must not confirm the LSN to Postgres, or
// the server recycles the log of transactions the index never received and the
// re-seed on restart is the only remaining repair.
func (a *Adapter) ConfirmCheckpoint(cp mirror.Checkpoint) {
	if a.flushFailure() != nil {
		return
	}
	lsn := cdc.LSNFromCheckpoint(cp)
	if err := a.flushIndex(lsn); err != nil {
		a.log.Error("postgres/submodel: identity index write failed, terminating the stream",
			"lsn", lsn, "error", err)
		a.flushErr.CompareAndSwap(nil, &err)
		if cancel := a.stopStream.Load(); cancel != nil {
			(*cancel)()
		}
		return
	}
	a.streamer.ConfirmLSN(lsn)
}

// flushFailure returns the latched index-write error, if any.
func (a *Adapter) flushFailure() error {
	if err := a.flushErr.Load(); err != nil {
		return *err
	}
	return nil
}

func (a *Adapter) emitTransaction(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	// The values this commit wrote, taken from its own WAL tuples. The
	// reconstruction below re-reads the changed rows to recover their
	// structure, and that read happens when the adapter gets to the event —
	// late enough for a following write to have replaced the value. The
	// overlay puts this commit's value back on top. See walvalues.go.
	overlay := newWalOverlay(tg.Changes)

	if !tg.Tables["submodel"] {
		// A full submodel rewrite (handled below) already reconstructs
		// everything via readFullSubmodel, so element-only resolution only
		// needs to run when the submodel row itself wasn't touched. The
		// element branch times its own reconstruct and handoff spans.
		return a.handleElementChanges(ctx, tg, ch, lastSent, overlay)
	}

	var reconstructStart time.Time
	if a.metrics != nil {
		reconstructStart = time.Now()
	}

	// BaSyx Go implements a PUT as a delete of the old row plus an insert of
	// a new one (same business identifier) inside one transaction, so the
	// first change on the root table is not the net effect. Classify per
	// business identifier; one commit may touch several submodels.
	var events []event.Event
	for _, r := range cdc.ClassifyRootChanges(tg.Changes, "submodel", a.rootChangeIDFunc(tg.Changes)) {
		switch r.Outcome {
		case cdc.RootCreated:
			events = append(events, a.handleRead(ctx, r.ID, event.SmCreated, tg.CommitTime, overlay))
		case cdc.RootUpdated:
			events = append(events, a.handleRead(ctx, r.ID, event.SmUpdated, tg.CommitTime, overlay))
		case cdc.RootDeleted:
			events = append(events, a.handleDelete(r.Last, tg.CommitTime))
		}
	}
	if len(events) == 0 {
		// No event produced for this transaction — emit a checkpoint-only
		// item so the durable checkpoint advances. Reconstruction found
		// nothing to build; the span is still recorded (zero or near-zero)
		// so the harness sees every transaction, not only the eventful ones.
		a.recordSpanFrom(measure.SpanReconstruct, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), reconstructStart)
		handoff := time.Now()
		item := mirror.StreamItem{
			Checkpoint:     cdc.LSNToCheckpoint(tg.CommitLSN),
			CheckpointOnly: true,
			CommitID:       cdc.CommitIDFromLSN(tg.CommitLSN),
		}
		select {
		case ch <- item:
			*lastSent = tg.CommitLSN
		case <-ctx.Done():
			return ctx.Err()
		}
		a.recordSpanFrom(measure.SpanHandoff, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), handoff)
		return nil
	}

	a.recordSpanFrom(measure.SpanReconstruct, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), reconstructStart)
	handoff := time.Now()
	if err := emitCommitEvents(ctx, tg, events, ch, lastSent); err != nil {
		return err
	}
	a.recordSpanFrom(measure.SpanHandoff, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), handoff)
	return nil
}

// emitCommitEvents hands the events of one commit to the pipeline, one
// StreamItem each. Only the LAST item carries the commit's own LSN as
// checkpoint, earlier ones carry the previous item's: mirror.Run durably
// stores the checkpoint after each publish, so if an earlier item carried
// tg.CommitLSN, a crash between two items would resume past the commit and
// drop the rest. A crash mid-commit replays the whole commit (at-least-once).
func emitCommitEvents(ctx context.Context, tg cdc.TxGroup, events []event.Event, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	prevLSN := *lastSent
	for i, ev := range events {
		cpLSN := prevLSN
		if i == len(events)-1 {
			cpLSN = tg.CommitLSN
		}
		item := mirror.StreamItem{
			Event:      ev,
			Checkpoint: cdc.LSNToCheckpoint(cpLSN),
			CommitID:   cdc.CommitIDFromLSN(tg.CommitLSN),
		}
		select {
		case ch <- item:
			*lastSent = cpLSN
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// rootChangeIDFunc returns the resolver of a submodel change to the
// submodel's business identifier. The tuple carries it. A delete under
// REPLICA IDENTITY default does not; it is then resolved from an earlier
// insert or update of the same surrogate id in this commit, and failing that
// from the identity index (advanced only after the commit's events are
// emitted, so it knows rows from earlier commits only).
func (a *Adapter) rootChangeIDFunc(changes []cdc.Change) func(cdc.Change) string {
	seen := make(map[string]string)
	for _, c := range changes {
		if c.Table != "submodel" {
			continue
		}
		if id := string(c.Columns["submodel_identifier"]); id != "" {
			seen[string(c.Columns["id"])] = id
		}
	}
	return func(c cdc.Change) string {
		if id := string(c.Columns["submodel_identifier"]); id != "" {
			return id
		}
		if c.Type != cdc.Delete {
			return ""
		}
		surrogate := string(c.Columns["id"])
		if id, ok := seen[surrogate]; ok {
			return id
		}
		if id, ok := a.indexSubmodelIdentifier(surrogate); ok {
			return id
		}
		return ""
	}
}

// recordSpan records one completed span when metrics are enabled. It is a
// no-op in the default configuration (a.metrics nil), which is how the hot path
// stays free of timestamp bookkeeping. The spans join the harness's ground
// truth on the commit's LSN-derived identifier (the same one that travels on
// the wire payload), which is why every postgres span now carries it; the
// microsecond-exact commitTime remains in the span as the join's fallback.
func (a *Adapter) recordSpan(name measure.SpanName, commitTime time.Time, commitID string, begin, end time.Time) {
	if a.metrics == nil {
		return
	}
	a.metrics.RecordSpan(measure.Span{
		Name:       name,
		Source:     SourceName,
		CommitTime: commitTime,
		CommitID:   commitID,
		Begin:      begin,
		End:        end,
	})
}

// recordSpanFrom is recordSpan with End stamped now; used right after the phase
// being timed completed. commitID is the LSN-derived correlation identifier,
// kept in the span so the harness's commit key matches the pipeline spans that
// carry the same item's identifier (both are grouped under the commit LSN).
func (a *Adapter) recordSpanFrom(name measure.SpanName, commitTime time.Time, commitID string, begin time.Time) {
	if a.metrics == nil {
		return
	}
	a.recordSpan(name, commitTime, commitID, begin, time.Now())
}

// handleRead reads the submodel by business identifier and builds a
// whole-submodel event of the given type. After a PUT the identifier points at
// the freshly inserted row, so the read-back sees the new state. A failed read
// degrades to an id-only event.
func (a *Adapter) handleRead(ctx context.Context, smID string, typ event.SubmodelEventType, ts time.Time, overlay *walOverlay) event.Event {
	sm, err := a.readFullSubmodel(ctx, smID, overlay)
	if err != nil {
		a.log.Error("postgres/submodel: read after write failed, emitting id-only", "submodel_id", smID, "error", err)
		return &event.SubmodelEvent{Type: typ, Submodel: newMinimalSubmodel(smID), Timestamp: ts}
	}
	return &event.SubmodelEvent{Type: typ, Submodel: sm, Timestamp: ts}
}

func (a *Adapter) handleDelete(c cdc.Change, ts time.Time) event.Event {
	smID := string(c.Columns["submodel_identifier"])
	if smID == "" {
		// A backlog DELETE generated under REPLICA IDENTITY default: the
		// business id is not in the tuple and the row is gone, so no live query
		// can help. The index still holds the mapping — it is advanced only
		// after this transaction's events are emitted — and, unlike the
		// process-local cache this used to consult, it survives a restart, so a
		// delete from the backlog resolves on a cold process too.
		surrogateID := string(c.Columns["id"])
		var ok bool
		smID, ok = a.indexSubmodelIdentifier(surrogateID)
		if !ok {
			a.log.Warn("postgres/submodel: delete with unresolvable surrogate, emitting empty id",
				"surrogate_id", surrogateID)
		}
	}
	return &event.SubmodelEvent{Type: event.SmDeleted, Submodel: newMinimalSubmodel(smID), Timestamp: ts}
}

func newMinimalSubmodel(id string) aastypes.ISubmodel {
	return aastypes.NewSubmodel(id)
}

// resolvedElement is one distinct root SubmodelElement touched by a
// transaction, with the change type to report for it. idShortPath carries the
// WAL tuple's idshort_path when the commit wrote the root's own
// submodel_element row (always for a delete, which is what classifies it as
// one); it is empty for a detail-table-only change, where handleElementChange
// falls back to the read-back element's idShort.
type resolvedElement struct {
	rootID      string
	smID        string
	typ         cdc.ChangeType
	idShortPath string
	// keyType is the root element's concrete key type as recorded in its
	// own WAL tuple (model_type); empty when the commit did not carry the
	// root row. Deletes use it to type the reference key of an element
	// that can no longer be read.
	keyType string
}

// smeRowInfo is the owner information a submodel_element tuple carries in the
// WAL. Insert/Update tuples always ship the full new row; Delete tuples do so
// because the table has REPLICA IDENTITY FULL (see New).
type smeRowInfo struct {
	submodelSurrogate string
	rootID            string
	idShortPath       string
	keyType           string
}

// handleElementChanges resolves WAL changes on SubmodelElement-family tables
// to their owning root SubmodelElement (BaSyx Go never bumps the `submodel`
// row for an element-only write) and emits one
// SmeCreated/SmeUpdated/SmeDeleted event per distinct root element touched in
// the transaction.
func (a *Adapter) handleElementChanges(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN, overlay *walOverlay) error {
	var reconstructStart time.Time
	if a.metrics != nil {
		reconstructStart = time.Now()
	}

	roots := a.resolveTouchedRoots(ctx, tg)

	var events []event.Event
	if a.wholeEntity {
		var err error
		events, err = a.buildWholeEntityEvents(ctx, roots, tg.CommitTime, overlay)
		if err != nil {
			// See the non-whole-entity branch below: abort before emitting
			// anything for this commit so it replays in full on restart
			// (at-least-once) rather than losing the update.
			return err
		}
	} else {
		for _, re := range roots {
			ev, err := a.handleElementChange(ctx, re, tg.CommitTime, overlay)
			if err != nil {
				// Abort before emitting anything for this commit. A read-back
				// failure is the one place an element event could be silently
				// lost in steady state: once a later commit's item advances the
				// flush LSN past this one, Postgres recycles this commit's WAL and
				// the event is gone for good. Returning the error terminates the
				// WAL stream; on restart mirror resumes from the last durably-
				// stored checkpoint — which precedes this commit, since nothing
				// here has advanced it — and replays the whole commit
				// (at-least-once). Duplicates from replay are acceptable.
				return err
			}
			events = append(events, ev)
		}
	}

	// A transaction touching only element tables may still produce zero events
	// (e.g. a write to an unrelated SubmodelElement variant that resolveTouchedRoots
	// does not track) — emit a checkpoint-only item so the durable checkpoint
	// advances. Reconstruction found nothing to build; the span is still
	// recorded so the harness sees every transaction.
	if len(events) == 0 {
		a.recordSpanFrom(measure.SpanReconstruct, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), reconstructStart)
		handoff := time.Now()
		item := mirror.StreamItem{
			Checkpoint:     cdc.LSNToCheckpoint(tg.CommitLSN),
			CheckpointOnly: true,
			CommitID:       cdc.CommitIDFromLSN(tg.CommitLSN),
		}
		select {
		case ch <- item:
			*lastSent = tg.CommitLSN
		case <-ctx.Done():
			return ctx.Err()
		}
		a.recordSpanFrom(measure.SpanHandoff, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), handoff)
		return nil
	}

	// One StreamItem per event; the checkpoint rule is on emitCommitEvents.
	a.recordSpanFrom(measure.SpanReconstruct, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), reconstructStart)
	handoff := time.Now()
	if err := emitCommitEvents(ctx, tg, events, ch, lastSent); err != nil {
		return err
	}
	a.recordSpanFrom(measure.SpanHandoff, tg.CommitTime, cdc.CommitIDFromLSN(tg.CommitLSN), handoff)
	return nil
}

// resolveTouchedRoots inspects tg for changes on SubmodelElement-family
// tables and resolves each to its owning root element (submodel_element's
// root_sme_id, which BaSyx Go sets to the element's own id for a top-level
// element). Rows are deduplicated by root id, in first-seen order, so a
// structural write that touches several rows under one root (e.g. creating a
// SubmodelElementCollection with children) yields a single event.
func (a *Adapter) resolveTouchedRoots(ctx context.Context, tg cdc.TxGroup) []resolvedElement {
	// First pass over the commit's submodel_element tuples. They classify the
	// event type (a direct Insert/Delete on an id that is itself a root wins;
	// anything else defaults to SmeUpdated) and carry the owner columns, so
	// most resolution needs no DB round-trip at all.
	directRootType := make(map[string]cdc.ChangeType)
	rowInfo := make(map[string]smeRowInfo)
	for _, c := range tg.Changes {
		if c.Table != "submodel_element" {
			continue
		}
		id := string(c.Columns["id"])
		if id == "" {
			continue
		}
		if c.Type == cdc.Insert || c.Type == cdc.Delete {
			directRootType[id] = c.Type
		}
		if surrogate := string(c.Columns["submodel_id"]); surrogate != "" {
			rowInfo[id] = smeRowInfo{
				submodelSurrogate: surrogate,
				rootID:            rootOfSMETuple(id, c.Columns["root_sme_id"]),
				idShortPath:       string(c.Columns["idshort_path"]),
				keyType:           keyTypeOfSMETuple(c.Columns["model_type"]),
			}
		}
	}

	rootIndex := make(map[string]bool)
	// identCache memoizes submodelIdentifier resolutions for this
	// transaction. Many rows under one root commonly share one submodel
	// surrogate (e.g. every child row of a newly-created
	// SubmodelElementCollection), so without this a single structural write
	// would re-run the index lookup — and, on a miss, the live query and the
	// noteIndexMiss log line — once per row instead of once per distinct
	// surrogate.
	identCache := make(map[string]string)
	var result []resolvedElement
	for _, c := range tg.Changes {
		col, monitored := smeIDColumn[c.Table]
		if !monitored {
			continue
		}
		smeID := string(c.Columns[col])
		if smeID == "" {
			// A DELETE tuple that carries only its own PK — possible for WAL
			// written before REPLICA IDENTITY FULL took effect (a backlog from
			// an older adapter version). Unresolvable, even live.
			a.log.Debug("postgres/submodel: element change with empty owner id, skipping",
				"table", c.Table, "type", c.Type)
			continue
		}

		smID, rootID, ok := a.resolveSMEOwner(ctx, rowInfo, c, smeID, identCache)
		if !ok || rootIndex[rootID] {
			continue
		}
		rootIndex[rootID] = true

		typ := cdc.Update
		if t, isRootChange := directRootType[rootID]; isRootChange {
			typ = t
		}
		// The commit carries the root's own submodel_element tuple whenever the
		// root row itself was written (always for a delete — that is what
		// classified it as Delete — and usually for an insert). Its
		// idshort_path column is then authoritative: it is what the log itself
		// recorded for this transaction.
		//
		// For a detail-table-only change — the value-only PATCH, and so the
		// common case — the tuple is absent and the index supplies the path as
		// of this commit. Only if the index cannot answer does the path stay
		// empty and handleElementChange fall back to the read-back element's
		// idShort, which is a live read and therefore wrong after a rename.
		path := rowInfo[rootID].idShortPath
		if path == "" {
			path = a.indexElementPath(rootID)
		}
		result = append(result, resolvedElement{
			rootID: rootID, smID: smID, typ: typ,
			idShortPath: path,
			keyType:     rowInfo[rootID].keyType,
		})
	}
	return result
}

// keyTypeOfSMETuple maps a submodel_element tuple's model_type column (the
// SDK's integer ModelType, as text) to its reference key type. Empty when the
// column is absent or not an integer.
func keyTypeOfSMETuple(raw []byte) string {
	n, err := strconv.Atoi(string(raw))
	if err != nil {
		return ""
	}
	return aasref.ModelTypeKeyType(aastypes.ModelType(n))
}

// resolveSMEOwner resolves a changed submodel_element.id to its owning
// submodel's business identifier and its root element's id.
//
// Three sources, in decreasing order of authority. If the commit itself carries
// the element's submodel_element tuple (rowInfo), that is the log speaking about
// its own transaction and nothing can be more current. Otherwise — the
// detail-table-only change, so the value-only PATCH and thus the common case —
// the identity index answers as of this commit, because it has not yet been
// advanced past it. Only a miss reaches the live query, which answers as of now
// and is the defect the index exists to remove; it is kept because dropping the
// change would be worse, and it is counted and logged so it cannot pass as
// normal.
func (a *Adapter) resolveSMEOwner(ctx context.Context, rowInfo map[string]smeRowInfo, c cdc.Change, smeID string, identCache map[string]string) (smID, rootID string, ok bool) {
	if info, has := rowInfo[smeID]; has {
		smID, ok := a.submodelIdentifier(ctx, info.submodelSurrogate, identCache)
		if !ok {
			return "", "", false
		}
		return smID, info.rootID, true
	}

	if c.Table == "submodel_element" && c.Type == cdc.Delete {
		// The row is gone and its delete tuple lacked the owner columns (WAL
		// backlog from before REPLICA IDENTITY FULL) — nothing to query.
		a.log.Warn("postgres/submodel: element delete without owner columns, dropping",
			"sme_id", smeID)
		return "", "", false
	}

	if smID, rootID, ok := a.indexSMEOwner(smeID); ok {
		return smID, rootID, true
	}
	a.noteIndexMiss("element owner", "sme_id", smeID, "table", c.Table, "change_type", string(c.Type))

	smID, rootID, err := a.queryOwner(ctx, smeID)
	if err != nil {
		a.log.Warn("postgres/submodel: failed to resolve element owner", "sme_id", smeID, "error", err)
		return "", "", false
	}
	return smID, rootID, true
}

// submodelIdentifier resolves a submodel surrogate id to the business
// identifier from the index, with a live query as the last resort. The submodel
// row always still exists on this path: a commit that deletes it touches the
// submodel table and takes the root branch, never element resolution.
//
// identCache memoizes resolutions across the calls resolveTouchedRoots makes
// for one transaction, so a surrogate shared by many changed rows is looked
// up (and, on an index miss, queried and logged) at most once per commit.
func (a *Adapter) submodelIdentifier(ctx context.Context, surrogateID string, identCache map[string]string) (string, bool) {
	if smID, ok := identCache[surrogateID]; ok {
		return smID, true
	}
	if smID, ok := a.indexSubmodelIdentifier(surrogateID); ok {
		identCache[surrogateID] = smID
		return smID, true
	}
	a.noteIndexMiss("submodel identifier", "surrogate_id", surrogateID)

	smID, err := a.queryIdent(ctx, surrogateID)
	if err != nil {
		a.log.Warn("postgres/submodel: failed to resolve submodel surrogate",
			"surrogate_id", surrogateID, "error", err)
		return "", false
	}
	identCache[surrogateID] = smID
	return smID, true
}

// handleElementChange builds the SubmodelEvent for one resolved root
// element. Deletes never re-query the DB (the row is gone); the idShort path
// captured from the delete tuple identifies the element in the event. A
// read failure on Insert/Update returns an error rather than emitting a
// half-built element — there is no meaningful minimal-element fallback, so
// handleElementChanges aborts the stream and replays the whole commit on
// restart (at-least-once) instead of silently dropping the event.
func (a *Adapter) handleElementChange(ctx context.Context, re resolvedElement, ts time.Time, overlay *walOverlay) (event.Event, error) {
	if re.typ == cdc.Delete {
		return &event.SubmodelEvent{
			Type:               event.SmeDeleted,
			SubmodelID:         re.smID,
			ElementIDShortPath: re.idShortPath,
			ElementKeyType:     re.keyType,
			Timestamp:          ts,
		}, nil
	}

	elemType := event.SmeUpdated
	if re.typ == cdc.Insert {
		elemType = event.SmeCreated
	}

	elem, err := a.readElement(ctx, re.rootID, overlay)
	if err != nil {
		return nil, fmt.Errorf("read element %s after change: %w", re.rootID, err)
	}
	// ElementIDShortPath is load-bearing, not decorative. The payload layer
	// falls back to Element.IDShort() when it is empty
	// (event.submodelObservableRef), so a missing path is invisible in the
	// mirroring adapter's wire output — but the bridge's router reads it
	// directly as the event's change path, and an empty one makes an element
	// change look like a submodel-level event: it is then fanned out to every
	// BasicEventElement registration of the submodel rather than the matching
	// ones, and in the observable perspective it triggers the parent-change
	// cases (including spurious deletes) instead of the exact/below ones.
	// Found empirically by the bridge x PostgreSQL matrix cell.
	//
	// The WAL tuple's path wins when the commit carried it: it is what the
	// database itself recorded for that row, whereas the idShort below is a
	// reconstruction. The reconstruction is nonetheless exact here, because
	// resolveTouchedRoots collapses over root_sme_id (the TOPMOST ancestor,
	// not the parent), so
	// the root is always a top-level element, whose idshort_path is just its
	// idShort. AASd-128 bracket notation only ever appears on children, which
	// are never roots.
	path := re.idShortPath
	if path == "" {
		if s := elem.IDShort(); s != nil {
			path = *s
		}
	}
	if path == "" {
		// submodel_element.id_short is nullable in BaSyx Go's schema,
		// so both sources can come up empty. For a root this should not
		// happen — a root is a direct child of the Submodel, and AASd-117
		// requires an idShort there — so an empty path means the stored model
		// violates the metamodel, not that this code has a case to handle.
		//
		// Warn rather than emit silently anyway: a path-less element event is
		// exactly the degradation this code exists to prevent (the router
		// would treat it as a submodel-level event and fan it out to every
		// registration), and it must not be diagnosable only by noticing that
		// routing has gone quietly wrong. The event is still emitted —
		// dropping it would lose a real change.
		a.log.Warn("postgres/submodel: element event without idShort path, routing will degrade to submodel level",
			"root_id", re.rootID, "submodel_id", re.smID, "change_type", re.typ)
	}
	return &event.SubmodelEvent{
		Type:               elemType,
		SubmodelID:         re.smID,
		ElementIDShortPath: path,
		Element:            elem,
		Timestamp:          ts,
	}, nil
}

// buildWholeEntityEvents turns the transaction's resolved roots into one
// event.SubmodelEvent{Type: SmUpdated} per distinct submodel touched, reading
// each submodel back once regardless of how many roots resolved to it or
// whether any of them were deletes: a deleted child still leaves the
// submodel present, so SmUpdated with the post-change tree is always the
// correct event (whole-entity mode has no per-root create/update/delete
// distinction — that granularity is what SmeCreated/SmeUpdated/SmeDeleted
// exists for). Submodels are read in first-seen order among roots, deduped by
// smID, so a commit touching several submodels emits one event per submodel
// rather than depending on iteration order of a map.
func (a *Adapter) buildWholeEntityEvents(ctx context.Context, roots []resolvedElement, ts time.Time, overlay *walOverlay) ([]event.Event, error) {
	var order []string
	seen := make(map[string]bool)
	for _, re := range roots {
		if !seen[re.smID] {
			seen[re.smID] = true
			order = append(order, re.smID)
		}
	}

	var events []event.Event
	for _, smID := range order {
		sm, err := a.readFullSubmodel(ctx, smID, overlay)
		if err != nil {
			return nil, fmt.Errorf("read submodel %s after element change: %w", smID, err)
		}
		events = append(events, &event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm, Timestamp: ts})
	}
	return events, nil
}

func (a *Adapter) Close() error {
	// The replication slot and publication are intentionally NOT dropped here:
	// the slot is persistent so it retains WAL across restarts, and dropping it
	// would release that WAL and lose any changes made while the adapter was
	// down. Both are reused on the next start (see CreateSlot/CreatePublication).
	a.streamer.Close()
	if a.index == nil {
		return nil
	}
	// Reported once at shutdown rather than only per occurrence: a run that
	// never missed says so, and one that did says how often without the
	// operator having to count warnings.
	a.log.Info("postgres/submodel: identity index closing", "index_misses", a.indexMisses.Load())
	return a.index.Close()
}
