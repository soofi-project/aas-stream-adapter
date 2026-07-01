package submodel

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

const DefaultSlotName = "aas_stream_adapter_submodel"
const DefaultPublicationName = "aas_stream_adapter_submodel_pub"

var monitoredTables = []string{"submodel", "submodel_payload", "submodel_semantic_id_reference"}

const SourceName = "postgresql-submodel-repo"

type Adapter struct {
	streamer    *cdc.WalStreamer
	slotName    string
	publication string
	surrogate   *surrogateCache
	log         *slog.Logger
}

type surrogateCache struct {
	mu sync.RWMutex
	m  map[string]string
}

func newSurrogateCache() *surrogateCache {
	return &surrogateCache{m: make(map[string]string)}
}

func (c *surrogateCache) Set(surrogateID, submodelID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[surrogateID] = submodelID
}

func (c *surrogateCache) Get(surrogateID string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.m[surrogateID]
	return v, ok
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
		replURI = cfg.URI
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

	if err := streamer.CreatePublication(ctx); err != nil {
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	if err := streamer.CreateSlot(ctx); err != nil {
		_ = streamer.DropPublication(ctx)
		streamer.Close()
		return nil, fmt.Errorf("postgres/submodel: %w", err)
	}

	return &Adapter{
		streamer:    streamer,
		slotName:    slotName,
		publication: pubName,
		surrogate:   newSurrogateCache(),
		log:         logger,
	}, nil
}

func (a *Adapter) Name() string { return SourceName }

func (a *Adapter) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	startLSN := cdc.LSNFromCheckpoint(from)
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
			a.log.Error("postgres/submodel: WAL stream terminated", "error", err)
		}
	}
}

func (a *Adapter) handleTransaction(ctx context.Context, tg cdc.TxGroup, ch chan<- mirror.StreamItem, lastSent *pglogrepl.LSN) error {
	if !tg.Tables["submodel"] {
		return nil
	}

	var ev event.Event
	for _, c := range tg.Changes {
		if c.Table != "submodel" {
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
		return nil
	}

	item := mirror.StreamItem{
		Event:      ev,
		Checkpoint: cdc.LSNToCheckpoint(tg.CommitLSN),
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
	smID := string(c.Columns["submodel_identifier"])
	a.surrogate.Set(string(c.Columns["id"]), smID)

	sm, err := readFullSubmodel(ctx, a.streamer.QueryPool(), smID)
	if err != nil {
		a.log.Error("postgres/submodel: read after insert failed, emitting id-only", "submodel_id", smID, "error", err)
		return &event.SubmodelEvent{Type: event.SmCreated, Submodel: newMinimalSubmodel(smID), Timestamp: ts}
	}
	return &event.SubmodelEvent{Type: event.SmCreated, Submodel: sm, Timestamp: ts}
}

func (a *Adapter) handleUpdate(ctx context.Context, c cdc.Change, ts time.Time) event.Event {
	smID := string(c.Columns["submodel_identifier"])
	a.surrogate.Set(string(c.Columns["id"]), smID)

	sm, err := readFullSubmodel(ctx, a.streamer.QueryPool(), smID)
	if err != nil {
		a.log.Error("postgres/submodel: read after update failed, emitting id-only", "submodel_id", smID, "error", err)
		return &event.SubmodelEvent{Type: event.SmUpdated, Submodel: newMinimalSubmodel(smID), Timestamp: ts}
	}
	return &event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm, Timestamp: ts}
}

func (a *Adapter) handleDelete(c cdc.Change, ts time.Time) event.Event {
	surrogateID := string(c.Columns["id"])
	smID, ok := a.surrogate.Get(surrogateID)
	if !ok {
		a.log.Warn("postgres/submodel: delete with unresolvable surrogate, emitting empty id",
			"surrogate_id", surrogateID)
	}
	return &event.SubmodelEvent{Type: event.SmDeleted, Submodel: newMinimalSubmodel(smID), Timestamp: ts}
}

func newMinimalSubmodel(id string) aastypes.ISubmodel {
	return aastypes.NewSubmodel(id)
}

func (a *Adapter) Close() error {
	// The replication slot and publication are intentionally NOT dropped here:
	// the slot is persistent so it retains WAL across restarts, and dropping it
	// would release that WAL and lose any changes made while the adapter was
	// down. Both are reused on the next start (see CreateSlot/CreatePublication).
	a.streamer.Close()
	return nil
}
