package aas

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

const DefaultSlotName = "aas_stream_adapter_aas"
const DefaultPublicationName = "aas_stream_adapter_aas_pub"

var monitoredTables = []string{"aas", "aas_payload", "asset_information", "aas_submodel_reference", "aas_submodel_reference_key"}

const SourceName = "postgresql-aas-repo"

type Adapter struct {
	// Notifier implements mirror.ReadyNotifier; Start signals it once the source
	// is observing changes.
	ready.Notifier

	streamer    *cdc.WalStreamer
	slotName    string
	publication string
	log         *slog.Logger

	// read and confirm are seams over the database read-back and the
	// replication acknowledgement; nil means the real streamer. They exist so
	// the emit path can be unit-tested without a database.
	read    func(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error)
	confirm func(lsn pglogrepl.LSN)
}

func (a *Adapter) readAAS(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error) {
	if a.read != nil {
		return a.read(ctx, aasID)
	}
	return readFullAAS(ctx, a.streamer.QueryPool(), aasID)
}

func (a *Adapter) confirmLSN(lsn pglogrepl.LSN) {
	if a.confirm != nil {
		a.confirm(lsn)
		return
	}
	a.streamer.ConfirmLSN(lsn)
}

type Config struct {
	URI             string
	ReplURI         string
	QueryURI        string
	SlotName        string
	PublicationName string
	Logger          *slog.Logger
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
		return nil, fmt.Errorf("postgres/aas: %w", err)
	}

	// Before anything is created in the database: the mapping below decodes
	// BaSyx Go's normalised tables directly, and a schema it was not verified
	// against fails silently rather than loudly. See cdc.VerifySchemaVersion.
	if err := streamer.VerifySchemaVersion(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/aas: %w", err)
	}

	if err := streamer.CreatePublication(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/aas: %w", err)
	}

	// aas_submodel_reference and aas_submodel_reference_key also need FULL: a
	// DELETE on either only replicates its primary key by default, which is
	// not the column handleSideTableChanges resolves the owning AAS from
	// (aas_id / reference_id respectively).
	if err := streamer.EnsureReplicaIdentityFull(ctx, "aas", "aas_submodel_reference", "aas_submodel_reference_key"); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/aas: %w", err)
	}

	if err := streamer.CreateSlot(ctx); err != nil {
		_ = streamer.DropPublication(ctx)
		streamer.Close()
		return nil, fmt.Errorf("postgres/aas: %w", err)
	}

	return &Adapter{
		streamer:    streamer,
		slotName:    slotName,
		publication: pubName,
		log:         logger,
	}, nil
}

func (a *Adapter) Name() string { return SourceName }

func (a *Adapter) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	startLSN := cdc.LSNFromCheckpoint(from)
	// The replication slot was created in New, so every change from here on
	// is retained for the stream: a producer may start writing.
	a.Signal()
	ch := make(chan mirror.StreamItem)
	go a.streamLoop(ctx, startLSN, ch)
	return ch, nil
}

func (a *Adapter) streamLoop(ctx context.Context, startLSN pglogrepl.LSN, ch chan<- mirror.StreamItem) {
	defer close(ch)

	// lastSent tracks the CommitLSN of the most recently emitted StreamItem.
	// It is confirmed as durably stored only once the *next* item is accepted
	// downstream (see handleTransaction).
	lastSent := startLSN
	handler := func(tg cdc.TxGroup) error {
		return a.handleTransaction(ctx, tg, ch, &lastSent)
	}
	if err := a.streamer.Stream(ctx, startLSN, handler); err != nil {
		if ctx.Err() == nil {
			a.log.Error("postgres/aas: WAL stream terminated", "error", err)
		}
	}
}

func (a *Adapter) handleTransaction(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	if !tg.Tables["aas"] {
		// asset_information and aas_submodel_reference(_key) are part of the
		// AAS entity but are written without ever touching the aas row
		// itself — BaSyx Go's PUT /shells/{id}/asset-information and the
		// submodel-ref create/delete endpoints only write these tables.
		// Gating on tg.Tables["aas"] alone would silently drop both the
		// event and the checkpoint advance for that traffic.
		return a.handleSideTableChanges(ctx, tg, ch, lastSent)
	}

	// BaSyx Go implements a PUT as a delete of the old row plus an insert of
	// a new one (same business identifier) inside one transaction, so the
	// first change on the root table is not the net effect. Classify per
	// business identifier; one commit may touch several shells.
	var events []event.Event
	for _, r := range cdc.ClassifyRootChanges(tg.Changes, "aas", func(c cdc.Change) string { return string(c.Columns["aas_id"]) }) {
		switch r.Outcome {
		case cdc.RootCreated:
			events = append(events, a.handleRead(ctx, r.ID, event.AasCreated, tg.CommitTime))
		case cdc.RootUpdated:
			events = append(events, a.handleRead(ctx, r.ID, event.AasUpdated, tg.CommitTime))
		case cdc.RootDeleted:
			events = append(events, a.handleDelete(r.Last, tg.CommitTime))
		}
	}
	return a.emit(ctx, tg, events, ch, lastSent)
}

// handleSideTableChanges handles a transaction that did not touch the aas
// row itself but did touch asset_information or aas_submodel_reference(_key)
// — tables that are part of the AAS entity but written independently of it
// (see the call site in handleTransaction). It resolves the owning AAS from
// whichever such change comes first and emits an AasUpdated event for it, or
// falls back to a checkpoint-only item if none of the changes could be
// resolved to an owning AAS (e.g. a reference-key delete without a
// resolvable reference_id).
func (a *Adapter) handleSideTableChanges(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	var events []event.Event
	for _, c := range tg.Changes {
		aasID, ok := a.resolveAasIDForSideTableChange(ctx, c)
		if !ok {
			continue
		}
		aas, err := a.readAAS(ctx, aasID)
		if err != nil {
			a.log.Error("postgres/aas: read after side-table change failed, emitting id-only", "aas_id", aasID, "error", err)
			events = append(events, &event.AasEvent{Type: event.AasUpdated, AAS: newMinimalAAS(aasID), Timestamp: tg.CommitTime})
		} else {
			events = append(events, &event.AasEvent{Type: event.AasUpdated, AAS: aas, Timestamp: tg.CommitTime})
		}
		break
	}
	return a.emit(ctx, tg, events, ch, lastSent)
}

// resolveAasIDForSideTableChange resolves c to the business identifier of
// the AAS it belongs to, for the side tables handleSideTableChanges cares
// about. ok is false for any other table, or when the resolving query fails
// (row already gone, unresolvable surrogate).
func (a *Adapter) resolveAasIDForSideTableChange(ctx context.Context, c cdc.Change) (aasID string, ok bool) {
	pool := a.streamer.QueryPool()
	var err error
	switch c.Table {
	case "asset_information":
		aasID, err = resolveAasIDFromSurrogate(ctx, pool, string(c.Columns["asset_information_id"]))
	case "aas_submodel_reference":
		aasID, err = resolveAasIDFromSurrogate(ctx, pool, string(c.Columns["aas_id"]))
	case "aas_submodel_reference_key":
		aasID, err = resolveAasIDFromSubmodelReferenceKey(ctx, pool, string(c.Columns["reference_id"]))
	default:
		return "", false
	}
	if err != nil {
		a.log.Error("postgres/aas: resolve owning aas for side-table change failed", "table", c.Table, "error", err)
		return "", false
	}
	return aasID, true
}

// emit sends the events of one commit as StreamItems, one each, falling back
// to a single checkpoint-only item when there are none so the durable
// checkpoint still advances for transactions with no mapped event.
//
// Only the LAST item carries the commit's own LSN as checkpoint, earlier ones
// carry the previous item's: mirror.Run durably stores the checkpoint after
// each publish, so a crash between two items must not resume past the commit.
// A crash mid-commit replays the whole commit (at-least-once).
func (a *Adapter) emit(ctx context.Context, tg cdc.TxGroup, events []event.Event, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	if len(events) == 0 {
		events = []event.Event{nil}
	}
	prevLSN := *lastSent
	for i, ev := range events {
		cpLSN := prevLSN
		if i == len(events)-1 {
			cpLSN = tg.CommitLSN
		}
		item := mirror.StreamItem{
			Checkpoint:     cdc.LSNToCheckpoint(cpLSN),
			CheckpointOnly: ev == nil,
			CommitID:       cdc.CommitIDFromLSN(tg.CommitLSN),
		}
		if ev != nil {
			item.Event = ev
		}
		select {
		case ch <- item:
			// The unbuffered channel and mirror.Run's strictly sequential
			// publish-then-store loop guarantee that once this send is received,
			// the previously sent item has been published and its checkpoint
			// durably stored. Only then is its LSN safe to acknowledge to Postgres.
			a.confirmLSN(*lastSent)
			*lastSent = cpLSN
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// handleRead reads the shell by business identifier and builds an event of
// the given type. After a PUT the identifier points at the freshly inserted
// row, so the read-back sees the new state. A failed read degrades to an
// id-only event.
func (a *Adapter) handleRead(ctx context.Context, aasID string, typ event.AasEventType, ts time.Time) event.Event {
	aas, err := a.readAAS(ctx, aasID)
	if err != nil {
		a.log.Error("postgres/aas: read after write failed, emitting id-only", "aas_id", aasID, "error", err)
		return &event.AasEvent{Type: typ, AAS: newMinimalAAS(aasID), Timestamp: ts}
	}
	return &event.AasEvent{Type: typ, AAS: aas, Timestamp: ts}
}

func (a *Adapter) handleDelete(c cdc.Change, ts time.Time) event.Event {
	aasID := string(c.Columns["aas_id"])
	if aasID == "" {
		a.log.Warn("postgres/aas: delete with unresolvable surrogate, emitting empty id",
			"surrogate_id", string(c.Columns["id"]))
	}
	return &event.AasEvent{Type: event.AasDeleted, AAS: newMinimalAAS(aasID), Timestamp: ts}
}

func newMinimalAAS(id string) aastypes.IAssetAdministrationShell {
	// AssetInformation is a required field of AssetAdministrationShell (not
	// optional per the metamodel); passing nil here builds a shell the SDK's
	// own jsonization package cannot serialise (it panics dereferencing the
	// nil interface), so this fallback path — used when the post-write read
	// fails — must still supply a minimal-but-valid one.
	return aastypes.NewAssetAdministrationShell(id, aastypes.NewAssetInformation(aastypes.AssetKindInstance))
}

func (a *Adapter) Close() error {
	// The replication slot and publication are intentionally NOT dropped here:
	// the slot is persistent so it retains WAL across restarts, and dropping it
	// would release that WAL and lose any changes made while the adapter was
	// down. Both are reused on the next start (see CreateSlot/CreatePublication).
	a.streamer.Close()
	return nil
}
