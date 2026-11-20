package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// Deriver turns commits into the events of one outbox stream.
//
// Derivation is split in two because it reads two states of the same
// transaction. Resolve runs before the commit is applied and sees the replica
// at C-1: that is where a deleted row's owner and path still are, where a
// value-only update's element still has its path, and where the net-effect
// classification (created, updated or deleted within C) gets its answer.
// Derive runs after the apply and sees the replica at C: the surviving roots
// are reconstructed from it.
type Deriver interface {
	Resolve(ctx context.Context, q pgq.Querier, tg cdc.TxGroup) (Derivation, error)
}

// Derivation is the state a Deriver carries from Resolve to Derive.
type Derivation interface {
	// Derive returns the commit's events for the stream, in emission order.
	Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error)
}

// Stream names one outbox stream and the deriver that fills it.
type Stream struct {
	Name    string
	Deriver Deriver
}

// EngineConfig wires one engine: one slot, one replica, several streams.
type EngineConfig struct {
	Streamer *cdc.WalStreamer
	DB       *DB
	Streams  []Stream
	// StartLSN is the replica's position from Prepare.
	StartLSN pglogrepl.LSN
	// Live, when set, is where derivation reads instead of the replica
	// transaction: the primary pool, for the measurement-only
	// SOURCE_CONTENT_READ=live. The apply and the outbox still run, so the
	// delivery path is the same; only the content is read back live, which
	// is the defect this engine exists to remove.
	Live    pgq.Querier
	Metrics measure.Recorder
	Logger  *slog.Logger
	// Hooks are test-only failpoints.
	Hooks Hooks
}

// Hooks inject failures at the crash points the design has to survive. All
// nil in production.
type Hooks struct {
	// AfterApply runs inside the replica transaction, after the apply and
	// before the outbox rows; an error rolls the transaction back.
	AfterApply func(lsn pglogrepl.LSN) error
	// AfterCommit runs after the replica transaction committed and before the
	// slot is confirmed; an error stops the engine.
	AfterCommit func(lsn pglogrepl.LSN) error
}

// ErrHook marks a failure a test hook injected.
var ErrHook = errors.New("replica: injected failure")

// Engine applies the WAL to the replica and fills the outbox.
type Engine struct {
	cfg     EngineConfig
	applier *Applier
	log     *slog.Logger

	mu      sync.Mutex
	signals map[string][]chan struct{}
	applied pglogrepl.LSN
	commits commitTimes
}

// committedAt returns when this process committed the replica transaction of
// lsn, if it still remembers.
func (e *Engine) committedAt(lsn pglogrepl.LSN) (time.Time, bool) { return e.commits.get(lsn) }

// NewEngine returns an engine for cfg.
func NewEngine(cfg EngineConfig) *Engine {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Engine{
		cfg:     cfg,
		applier: NewApplier(),
		log:     log,
		signals: make(map[string][]chan struct{}),
		applied: cfg.StartLSN,
	}
}

// Applied returns the commit LSN the replica has durably reached.
func (e *Engine) Applied() pglogrepl.LSN {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.applied
}

// subscribe returns a channel that receives a token whenever a commit with
// events for stream has been made durable. Tokens coalesce.
func (e *Engine) subscribe(stream string) <-chan struct{} {
	ch := make(chan struct{}, 1)
	e.mu.Lock()
	e.signals[stream] = append(e.signals[stream], ch)
	e.mu.Unlock()
	return ch
}

func (e *Engine) signal(stream string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, ch := range e.signals[stream] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Run streams from the replica's position and processes every commit until
// ctx ends or a commit fails. A failed commit stops the engine with its
// transaction rolled back and the slot unconfirmed past the last good commit,
// so a restart redelivers it.
func (e *Engine) Run(ctx context.Context) error {
	e.log.Info("replica: engine streaming", "from", e.cfg.StartLSN, "streams", len(e.cfg.Streams))
	return e.cfg.Streamer.Stream(ctx, e.cfg.StartLSN, func(tg cdc.TxGroup) error {
		return e.process(ctx, tg)
	})
}

// process handles one commit in one replica transaction:
//
//  1. LSN guard: a commit at or below the replica's position is already in
//     it (redelivered after a crash between commit and slot confirm).
//  2. Resolve against the pre-apply state, per stream.
//  3. Apply the commit's rows.
//  4. Derive per stream against the post-apply state.
//  5. Write the events to the outbox, (stream, lsn, seq).
//  6. Advance adapter_replica_state.
//  7. Commit, confirm the slot, wake the drains.
func (e *Engine) process(ctx context.Context, tg cdc.TxGroup) error {
	commitID := cdc.CommitIDFromLSN(tg.CommitLSN)
	written := map[string]int{}
	var applyBegin, applyEnd, deriveEnd time.Time
	skipped := false

	err := e.cfg.DB.InTx(ctx, func(tx *Tx) error {
		return tx.Raw(func(c *pgx.Conn) error {
			lsn, ok, err := ReadState(ctx, c)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("replica: the replica holds no state; it was never seeded")
			}
			if tg.CommitLSN <= lsn {
				skipped = true
				return nil
			}

			read := pgq.Querier(c)
			if e.cfg.Live != nil {
				read = e.cfg.Live
			}

			applyBegin = time.Now()
			derivations := make([]Derivation, len(e.cfg.Streams))
			for i, s := range e.cfg.Streams {
				d, err := s.Deriver.Resolve(ctx, read, tg)
				if err != nil {
					return fmt.Errorf("replica: resolve %s at %s: %w", s.Name, commitID, err)
				}
				derivations[i] = d
			}
			if err := e.applier.Apply(ctx, c.PgConn(), tg.Changes); err != nil {
				return fmt.Errorf("replica: apply %s: %w", commitID, err)
			}
			applyEnd = time.Now()
			if h := e.cfg.Hooks.AfterApply; h != nil {
				if err := h(tg.CommitLSN); err != nil {
					return err
				}
			}

			batch := &pgx.Batch{}
			for i, s := range e.cfg.Streams {
				if derivations[i] == nil {
					continue
				}
				evs, err := derivations[i].Derive(ctx, read)
				if err != nil {
					return fmt.Errorf("replica: derive %s at %s: %w", s.Name, commitID, err)
				}
				for seq, ev := range evs {
					payload, err := event.Encode(ev)
					if err != nil {
						return fmt.Errorf("replica: encode %s event %d at %s: %w", s.Name, seq, commitID, err)
					}
					batch.Queue(`INSERT INTO `+outboxTable+` (stream, lsn, seq, commit_id, payload)
						VALUES ($1, $2::pg_lsn, $3, $4, $5)`, s.Name, tg.CommitLSN.String(), seq, commitID, payload)
				}
				written[s.Name] = len(evs)
			}
			deriveEnd = time.Now()
			batch.Queue(`UPDATE `+stateTable+` SET lsn = $1::pg_lsn WHERE id = 1`, tg.CommitLSN.String())
			if err := c.SendBatch(ctx, batch).Close(); err != nil {
				return fmt.Errorf("replica: write outbox and state at %s: %w", commitID, err)
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	commitEnd := time.Now()

	if h := e.cfg.Hooks.AfterCommit; h != nil {
		if err := h(tg.CommitLSN); err != nil {
			return err
		}
	}
	e.cfg.Streamer.ConfirmLSN(tg.CommitLSN)
	if skipped {
		return nil
	}
	e.mu.Lock()
	e.applied = tg.CommitLSN
	e.mu.Unlock()

	e.commits.put(tg.CommitLSN, commitEnd)
	e.record(measure.SpanApply, tg, commitID, applyBegin, applyEnd)
	e.record(measure.SpanReconstruct, tg, commitID, applyEnd, deriveEnd)
	e.record(measure.SpanOutboxCommit, tg, commitID, deriveEnd, commitEnd)
	for name, n := range written {
		if n > 0 {
			e.signal(name)
		}
	}
	return nil
}

func (e *Engine) record(name measure.SpanName, tg cdc.TxGroup, commitID string, begin, end time.Time) {
	if e.cfg.Metrics == nil || begin.IsZero() {
		return
	}
	e.cfg.Metrics.RecordSpan(measure.Span{
		Name:       name,
		Source:     SourceName,
		CommitTime: tg.CommitTime,
		CommitID:   commitID,
		Begin:      begin,
		End:        end,
	})
}

// SourceName labels the engine's spans.
const SourceName = "postgres-replica"
