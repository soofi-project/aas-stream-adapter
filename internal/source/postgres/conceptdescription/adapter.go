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

	var ev event.Event
	for _, c := range tg.Changes {
		if c.Table != "concept_description" {
			continue
		}
		switch c.Type {
		case cdc.Insert:
			ev = a.handleInsert(ctx, c, tg.CommitTime)
		case cdc.Update:
			ev = a.handleUpdate(ctx, c, tg.CommitTime)
		case cdc.Delete:
			ev = a.handleDelete(c, tg.CommitTime)
		}
		break
	}
	if ev == nil {
		// No event produced for this transaction — emit a checkpoint-only
		// item so the durable checkpoint advances.
		item := mirror.StreamItem{
			Checkpoint:     cdc.LSNToCheckpoint(tg.CommitLSN),
			CheckpointOnly: true,
			CommitID:       cdc.CommitIDFromLSN(tg.CommitLSN),
		}
		select {
		case ch <- item:
			a.streamer.ConfirmLSN(*lastSent)
			*lastSent = tg.CommitLSN
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}

	item := mirror.StreamItem{
		Event:      ev,
		Checkpoint: cdc.LSNToCheckpoint(tg.CommitLSN),
		CommitID:   cdc.CommitIDFromLSN(tg.CommitLSN),
	}
	select {
	case ch <- item:
		// The unbuffered channel and mirror.Run's strictly sequential
		// publish-then-store loop guarantee that once this send is received,
		// the previously sent item has been published and its checkpoint
		// durably stored. Only then is its LSN safe to acknowledge to Postgres.
		a.streamer.ConfirmLSN(*lastSent)
		*lastSent = tg.CommitLSN
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (a *Adapter) handleInsert(ctx context.Context, c cdc.Change, ts time.Time) event.Event {
	cdID := string(c.Columns["id"])

	cd, err := readFullConceptDescription(ctx, a.streamer.QueryPool(), cdID)
	if err != nil {
		a.log.Error("postgres/conceptdescription: read after insert failed, emitting id-only",
			"cd_id", cdID, "error", err)
		return &event.ConceptDescriptionEvent{
			Type:               event.CdCreated,
			ConceptDescription: newMinimalCD(cdID),
			Timestamp:          ts,
		}
	}
	return &event.ConceptDescriptionEvent{
		Type:               event.CdCreated,
		ConceptDescription: cd,
		Timestamp:          ts,
	}
}

func (a *Adapter) handleUpdate(ctx context.Context, c cdc.Change, ts time.Time) event.Event {
	cdID := string(c.Columns["id"])

	cd, err := readFullConceptDescription(ctx, a.streamer.QueryPool(), cdID)
	if err != nil {
		a.log.Error("postgres/conceptdescription: read after update failed, emitting id-only",
			"cd_id", cdID, "error", err)
		return &event.ConceptDescriptionEvent{
			Type:               event.CdUpdated,
			ConceptDescription: newMinimalCD(cdID),
			Timestamp:          ts,
		}
	}
	return &event.ConceptDescriptionEvent{
		Type:               event.CdUpdated,
		ConceptDescription: cd,
		Timestamp:          ts,
	}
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
