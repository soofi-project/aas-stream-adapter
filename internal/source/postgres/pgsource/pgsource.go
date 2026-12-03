// Package pgsource assembles the PostgreSQL side of one process: one
// replication slot, one replica, one engine, and one outbox stream per
// logical source the process wires (the adapter one, the bridge four).
package pgsource

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// Stream is one outbox stream: its name, the deriver that fills it, the name
// its drain reports (the checkpoint key), and the primary tables it needs
// under REPLICA IDENTITY FULL.
type Stream struct {
	Name                string
	SourceName          string
	Deriver             replica.Deriver
	ReplicaIdentityFull []string
}

// Config configures one process's PostgreSQL side.
type Config struct {
	PrimaryURI string
	ReplicaURI string
	// Slot names the replication slot; the publication is Slot+"_pub".
	Slot    string
	Reseed  bool
	Live    bool
	Streams []Stream
	// SeedWorkers bounds the cold start's parallel copy streams (0 = 4).
	SeedWorkers int
	// MaxBatch bounds the commits per replica transaction (0 = the engine's default).
	MaxBatch int
	Metrics  measure.Recorder
	Logger   *slog.Logger
}

// Process is a prepared engine with its drains. The engine starts with the
// first drain's Start and runs until that context ends or a commit fails;
// either way every drain's channel closes, so the pipelines stop and the
// process restarts — the slot then redelivers whatever was not confirmed.
type Process struct {
	cfg      Config
	log      *slog.Logger
	primary  *pgxpool.Pool
	replica  *pgxpool.Pool
	lock     *replica.Lock
	db       *replica.DB
	streamer *cdc.WalStreamer
	engine   *replica.Engine
	drains   map[string]*replica.StreamSource

	startOnce  sync.Once
	closeOnce  sync.Once
	engineDone chan struct{}
	engineErr  error
}

// Open validates the primary and the replica, prepares the replica (resume or
// seed) and builds the engine. Nothing streams until a drain starts.
func Open(ctx context.Context, cfg Config) (*Process, error) {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	if cfg.SeedWorkers <= 0 {
		cfg.SeedWorkers = 4
	}
	pub := cfg.Slot + "_pub"
	p := &Process{cfg: cfg, log: log, drains: map[string]*replica.StreamSource{}, engineDone: make(chan struct{})}
	ok := false
	defer func() {
		if !ok {
			p.Close()
		}
	}()

	var err error
	if p.primary, err = pgxpool.New(ctx, cfg.PrimaryURI); err != nil {
		return nil, fmt.Errorf("postgres: primary pool: %w", err)
	}
	if p.streamer, err = cdc.NewWalStreamer(ctx, cdc.WalStreamerConfig{
		ReplURI: cdc.ReplicationURI(cfg.PrimaryURI), QueryURI: cfg.PrimaryURI,
		SlotName: cfg.Slot, Publication: pub, Logger: log,
	}); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	// The primary's version is one the reconstruction was checked against;
	// the replica's version is checked against the primary's in Prepare.
	if err := p.streamer.VerifySchemaVersion(ctx); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	var full []string
	for _, s := range cfg.Streams {
		for _, t := range s.ReplicaIdentityFull {
			if !slices.Contains(full, t) {
				full = append(full, t)
			}
		}
	}
	if err := p.streamer.EnsureReplicaIdentityFull(ctx, full...); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	if p.replica, err = replica.OpenPool(ctx, cfg.ReplicaURI); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	// Before Prepare, which may seed: a replica another process applies to
	// must not be touched, whatever SOURCE_REPLICA_RESEED permits.
	if p.lock, err = replica.LockReplica(ctx, p.replica); err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	prepared, err := replica.Prepare(ctx, replica.PrepareConfig{
		PrimaryReplURI: cdc.ReplicationURI(cfg.PrimaryURI),
		Primary:        p.primary,
		Replica:        p.replica,
		SlotName:       cfg.Slot,
		Publication:    pub,
		Reseed:         cfg.Reseed,
		SeedWorkers:    cfg.SeedWorkers,
		Logger:         log,
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	warnLegacySlots(ctx, p.primary, log)

	var live *sql.DB
	if cfg.Live {
		// database/sql over the primary pool: BaSyx Go's read path takes a
		// *sql.Tx, one read-only transaction per commit.
		live = stdlib.OpenDBFromPool(p.primary)
		log.Warn("SOURCE_CONTENT_READ=live: event content and identity are read from the primary at "+
			"processing time, not from the replica — a lagging adapter publishes the state of now, "+
			"not of the commit. Measurement mode, not an operating mode", "slot", cfg.Slot)
	}

	streams := make([]replica.Stream, len(cfg.Streams))
	for i, s := range cfg.Streams {
		streams[i] = replica.Stream{Name: s.Name, Deriver: s.Deriver}
	}
	p.db = replica.NewDB(p.replica)
	p.engine = replica.NewEngine(replica.EngineConfig{
		Streamer: p.streamer, DB: p.db, Streams: streams, StartLSN: prepared.StartLSN,
		Live: live, Metrics: cfg.Metrics, Logger: log, MaxBatch: cfg.MaxBatch,
	})
	for _, s := range cfg.Streams {
		p.drains[s.Name] = replica.NewStreamSource(p.engine, p.replica, s.Name, cfg.Metrics, log)
	}
	log.Info("postgres: replica ready", "slot", cfg.Slot, "start_lsn", prepared.StartLSN,
		"tables", len(prepared.Tables), "seeded", prepared.Seed != nil, "streams", len(cfg.Streams))
	ok = true
	return p, nil
}

// Source returns the drain of stream as a mirror source.
func (p *Process) Source(stream string) (mirror.SourceAdapter, error) {
	d, ok := p.drains[stream]
	if !ok {
		return nil, fmt.Errorf("postgres: no stream %q in this process", stream)
	}
	var name string
	for _, s := range p.cfg.Streams {
		if s.Name == stream {
			name = s.SourceName
		}
	}
	return &source{p: p, drain: d, name: name}, nil
}

// Err returns the engine's terminal error once it stopped.
func (p *Process) Err() error {
	select {
	case <-p.engineDone:
		return p.engineErr
	default:
		return nil
	}
}

func (p *Process) start(ctx context.Context) {
	p.startOnce.Do(func() {
		// The engine stops when the hold on the replica is lost: another
		// process could take the replica from then on.
		ectx, cancel := context.WithCancelCause(ctx)
		go func() {
			select {
			case <-p.lock.Lost():
				cancel(replica.ErrReplicaLockLost)
			case <-ectx.Done():
			}
		}()
		go func() {
			defer cancel(nil)
			err := p.engine.Run(ectx)
			if cause := context.Cause(ectx); errors.Is(cause, replica.ErrReplicaLockLost) {
				err = cause
			}
			if err != nil && ctx.Err() == nil {
				p.log.Error("postgres: replica engine stopped; the slot redelivers the failed commit on restart",
					"error", err)
			}
			p.engineErr = err
			close(p.engineDone)
		}()
	})
}

// Close stops streaming and releases the connections. Idempotent.
func (p *Process) Close() { p.closeOnce.Do(p.close) }

func (p *Process) close() {
	for _, d := range p.drains {
		d.Stop()
	}
	if p.streamer != nil {
		p.streamer.Close()
	}
	if p.db != nil {
		_ = p.db.Close()
	}
	// Before the pool: closing it waits for the lock's connection.
	p.lock.Release()
	if p.replica != nil {
		p.replica.Close()
	}
	if p.primary != nil {
		p.primary.Close()
	}
}

// source adapts one drain to the pipeline and ties its lifetime to the
// engine's.
type source struct {
	p     *Process
	drain *replica.StreamSource
	name  string
}

var (
	_ mirror.SourceAdapter       = (*source)(nil)
	_ mirror.CheckpointConfirmer = (*source)(nil)
	_ mirror.ReadyNotifier       = (*source)(nil)
)

func (s *source) Name() string {
	if s.name != "" {
		return s.name
	}
	return s.drain.Name()
}

func (s *source) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	s.p.start(ctx)
	dctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-s.p.engineDone:
		case <-dctx.Done():
		}
		cancel()
	}()
	ch, err := s.drain.Start(dctx, from)
	if err != nil {
		cancel()
		return nil, err
	}
	return ch, nil
}

func (s *source) ConfirmCheckpoint(cp mirror.Checkpoint) { s.drain.ConfirmCheckpoint(cp) }

// OnReady implements ready.Notifier: the slot exists once Open returned.
func (s *source) OnReady(fn func()) { s.drain.OnReady(fn) }

// Close closes the whole process; safe to call from every source.
func (s *source) Close() error {
	s.p.Close()
	return nil
}

// warnLegacySlots names replication slots the pre-replica adapter left
// behind. They no longer advance, so they retain WAL until
// max_slot_wal_keep_size invalidates them; dropping them is an operator
// decision, since another deployment might still own one.
func warnLegacySlots(ctx context.Context, q replica.Querier, log *slog.Logger) {
	rows, err := q.Query(ctx, `SELECT slot_name::text FROM pg_replication_slots
		WHERE slot_name LIKE 'aas\_stream\_adapter\_%' AND NOT active`)
	if err != nil {
		log.Debug("postgres: could not list legacy slots", "error", err)
		return
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(names) == 0 {
		return
	}
	log.Warn("postgres: inactive replication slots of the pre-replica adapter are retaining WAL; "+
		"drop them with pg_drop_replication_slot once no deployment uses them", "slots", names)
}
