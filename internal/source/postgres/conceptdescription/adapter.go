package conceptdescription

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

const DefaultSlotName = "aas_stream_adapter_cd"
const DefaultPublicationName = "aas_stream_adapter_cd_pub"

var monitoredTables = []string{"concept_description"}

const SourceName = "postgresql-concept-description-repo"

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
	read    func(ctx context.Context, cdID string) (aastypes.IConceptDescription, error)
	confirm func(lsn pglogrepl.LSN)
}

func (a *Adapter) readCD(ctx context.Context, cdID string) (aastypes.IConceptDescription, error) {
	if a.read != nil {
		return a.read(ctx, cdID)
	}
	return readFullConceptDescription(ctx, a.streamer.QueryPool(), cdID)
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
		return nil, fmt.Errorf("postgres/conceptdescription: %w", err)
	}

	// Before anything is created in the database: the mapping below decodes
	// BaSyx Go's normalised tables directly, and a schema it was not verified
	// against fails silently rather than loudly. See cdc.VerifySchemaVersion.
	if err := streamer.VerifySchemaVersion(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/conceptdescription: %w", err)
	}

	if err := streamer.CreatePublication(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/conceptdescription: %w", err)
	}

	if err := streamer.CreateSlot(ctx); err != nil {
		_ = streamer.DropPublication(ctx)
		streamer.Close()
		return nil, fmt.Errorf("postgres/conceptdescription: %w", err)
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
			a.log.Error("postgres/conceptdescription: WAL stream terminated", "error", err)
		}
	}
}

func (a *Adapter) handleTransaction(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	if !tg.Tables["concept_description"] {
		return nil
	}

	// BaSyx Go implements a PUT as a delete of the old row plus an insert of
	// a new one (same id) inside one transaction, so the first change on the
	// table is not the net effect. Classify per concept description; one
	// commit may touch several.
	var events []event.Event
	for _, r := range cdc.ClassifyRootChanges(tg.Changes, "concept_description", func(c cdc.Change) string { return string(c.Columns["id"]) }) {
		switch r.Outcome {
		case cdc.RootCreated:
			events = append(events, a.handleRead(ctx, r.ID, event.CdCreated, tg.CommitTime))
		case cdc.RootUpdated:
			events = append(events, a.handleRead(ctx, r.ID, event.CdUpdated, tg.CommitTime))
		case cdc.RootDeleted:
			events = append(events, a.handleDelete(r.Last, tg.CommitTime))
		}
	}
	return a.emit(ctx, tg, events, ch, lastSent)
}

// emit sends the events of one commit as StreamItems, one each, falling back
// to a single checkpoint-only item when there are none so the durable
// checkpoint still advances.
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

// handleRead reads the concept description by id and builds an event of the
// given type. After a PUT the id points at the freshly inserted row. A failed
// read degrades to an id-only event.
func (a *Adapter) handleRead(ctx context.Context, cdID string, typ event.ConceptDescriptionEventType, ts time.Time) event.Event {
	cd, err := a.readCD(ctx, cdID)
	if err != nil {
		a.log.Error("postgres/conceptdescription: read after write failed, emitting id-only",
			"cd_id", cdID, "error", err)
		return &event.ConceptDescriptionEvent{Type: typ, ConceptDescription: newMinimalCD(cdID), Timestamp: ts}
	}
	return &event.ConceptDescriptionEvent{Type: typ, ConceptDescription: cd, Timestamp: ts}
}

func (a *Adapter) handleDelete(c cdc.Change, ts time.Time) event.Event {
	cdID := string(c.Columns["id"])
	return &event.ConceptDescriptionEvent{
		Type:               event.CdDeleted,
		ConceptDescription: newMinimalCD(cdID),
		Timestamp:          ts,
	}
}

func newMinimalCD(id string) aastypes.IConceptDescription {
	return aastypes.NewConceptDescription(id)
}

func (a *Adapter) Close() error {
	// The replication slot and publication are intentionally NOT dropped here:
	// the slot is persistent so it retains WAL across restarts, and dropping it
	// would release that WAL and lose any changes made while the adapter was
	// down. Both are reused on the next start (see CreateSlot/CreatePublication).
	a.streamer.Close()
	return nil
}
