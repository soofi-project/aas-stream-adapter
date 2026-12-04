package replica

import (
	"context"
	"database/sql"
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

// RegistrationChanger is an optional extension of Derivation for a commit
// that may change the route index's registrations (it writes a
// BasicEventElement). The engine stores the answer with every outbox row of
// the commit, and the drain hands it on as
// mirror.StreamItem.ChangesRegistrations. A Derivation without it never
// changes registrations.
type RegistrationChanger interface {
	ChangesRegistrations() bool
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
	Live    *sql.DB
	Metrics measure.Recorder
	Logger  *slog.Logger
	// MaxBatch bounds the commits one replica transaction carries
	// (0 = DefaultMaxBatch; 1 = one commit per transaction).
	MaxBatch int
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
	// largestBatch is the most commits one transaction carried so far.
	largestBatch int
}

// LargestBatch reports the most commits one replica transaction carried.
func (e *Engine) LargestBatch() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.largestBatch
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
// ctx ends or a commit fails. A failed batch stops the engine with its
// transaction rolled back and the slot unconfirmed past the last good batch,
// so a restart redelivers it.
//
// The WAL is read on its own goroutine into a queue, and the engine takes
// every commit already waiting — up to MaxBatch — into one replica
// transaction. Inside it each commit is still resolved, applied and derived
// on its own, in order, so every derivation sees exactly the state of its
// commit; what the batch shares is the outbox write, the state update and the
// commit, and with it the fsync that dominates the cost of a commit. Under
// light load the queue holds one commit and nothing waits for a batch to fill.
func (e *Engine) Run(ctx context.Context) error {
	e.log.Info("replica: engine streaming", "from", e.cfg.StartLSN, "streams", len(e.cfg.Streams),
		"max_batch", e.maxBatch())
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := make(chan cdc.TxGroup, 4*e.maxBatch())
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- e.cfg.Streamer.Stream(ctx, e.cfg.StartLSN, func(tg cdc.TxGroup) error {
			select {
			case queue <- tg:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	for {
		var first cdc.TxGroup
		select {
		case first = <-queue:
		case err := <-streamDone:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
		batch := []cdc.TxGroup{first}
	fill:
		for len(batch) < e.maxBatch() {
			select {
			case tg := <-queue:
				batch = append(batch, tg)
			default:
				break fill
			}
		}
		if err := e.process(ctx, batch); err != nil {
			return err
		}
	}
}

// DefaultMaxBatch bounds how many commits one replica transaction carries.
const DefaultMaxBatch = 64

func (e *Engine) maxBatch() int {
	if e.cfg.MaxBatch > 0 {
		return e.cfg.MaxBatch
	}
	return DefaultMaxBatch
}

// commitResult is what one commit of a batch produced.
type commitResult struct {
	tg                              cdc.TxGroup
	commitID                        string
	applyBegin, applyEnd, deriveEnd time.Time
	written                         map[string]int
}

// process handles a batch of consecutive commits in one replica transaction.
// For each commit, in order:
//
//  1. LSN guard: a commit at or below the replica's position is already in
//     it. The slot redelivers such a commit after a crash between commit
//     and slot confirm, and after every restart: the confirmed position is
//     the commit record's start, and PostgreSQL skips only commits before it.
//  2. Resolve against the pre-apply state, per stream.
//  3. Apply the commit's rows.
//  4. Derive per stream against the post-apply state.
//
// Then, once for the batch: write the events to the outbox, (stream, lsn,
// seq); advance adapter_replica_state to the last commit; commit; confirm the
// slot; wake the drains. A crash loses the whole batch together — rows,
// outbox and position — which the slot redelivers.
func (e *Engine) process(ctx context.Context, batch []cdc.TxGroup) error {
	var results []commitResult
	var last pglogrepl.LSN

	err := e.cfg.DB.InTx(ctx, func(tx *Tx) error {
		var lsn pglogrepl.LSN
		var ok bool
		if err := tx.Raw(func(c *pgx.Conn) error {
			var err error
			lsn, ok, err = ReadState(ctx, c)
			return err
		}); err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("replica: the replica holds no state; it was never seeded")
		}
		out := &pgx.Batch{}
		for _, tg := range batch {
			if tg.CommitLSN <= lsn {
				continue
			}
			r, err := e.processCommit(ctx, tx, tg, out)
			if err != nil {
				return err
			}
			results = append(results, r)
			lsn = tg.CommitLSN
		}
		last = lsn
		if len(results) == 0 {
			return nil
		}
		out.Queue(`UPDATE `+stateTable+` SET lsn = $1::pg_lsn WHERE id = 1`, last.String())
		return tx.Raw(func(c *pgx.Conn) error {
			if err := c.SendBatch(ctx, out).Close(); err != nil {
				return fmt.Errorf("replica: write outbox and state up to %s: %w", cdc.CommitIDFromLSN(last), err)
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	commitEnd := time.Now()

	confirm := batch[len(batch)-1].CommitLSN
	if h := e.cfg.Hooks.AfterCommit; h != nil {
		if err := h(confirm); err != nil {
			return err
		}
	}
	// Every commit of the batch is durable or was already in the replica.
	e.cfg.Streamer.ConfirmLSN(confirm)
	if len(results) == 0 {
		return nil
	}
	e.mu.Lock()
	e.applied = last
	e.largestBatch = max(e.largestBatch, len(results))
	e.mu.Unlock()
	e.log.Debug("replica: batch committed", "commits", len(results), "lsn", last)

	woken := map[string]bool{}
	for _, r := range results {
		e.commits.put(r.tg.CommitLSN, commitEnd)
		e.record(measure.SpanApply, r.tg, r.commitID, r.applyBegin, r.applyEnd)
		e.record(measure.SpanReconstruct, r.tg, r.commitID, r.applyEnd, r.deriveEnd)
		// Until durable: a commit early in a batch waits for the rest of it.
		e.record(measure.SpanOutboxCommit, r.tg, r.commitID, r.deriveEnd, commitEnd)
		for name, n := range r.written {
			if n > 0 && !woken[name] {
				woken[name] = true
				e.signal(name)
			}
		}
	}
	return nil
}

// processCommit resolves, applies and derives one commit inside the batch's
// transaction and queues its outbox rows on out.
//
// Resolve and Derive read through the transaction's database/sql handle:
// event content comes from BaSyx Go's own read functions, which take a
// *sql.Tx, and the derivers' identity lookups go the same way so every read
// of a state is one view. The apply needs the pgx connection (text values
// without type OIDs), which is only reachable inside sql.Conn.Raw, where the
// *sql.Tx must not be touched. So the phases alternate: Resolve, Raw{apply},
// Derive.
func (e *Engine) processCommit(ctx context.Context, tx *Tx, tg cdc.TxGroup, out *pgx.Batch) (commitResult, error) {
	r := commitResult{tg: tg, commitID: cdc.CommitIDFromLSN(tg.CommitLSN), written: map[string]int{}}
	read, done, err := e.reads(ctx, tx)
	if err != nil {
		return r, err
	}
	defer done()

	r.applyBegin = time.Now()
	derivations := make([]Derivation, len(e.cfg.Streams))
	// Judged against the replica transaction itself, before the apply and
	// before Resolve consumes the filtered group, never against read: in
	// SOURCE_CONTENT_READ=live mode read is the primary, where the commit is
	// already visible and every update would look unchanged.
	var unchanged map[int]bool
	if err := tx.Raw(func(c *pgx.Conn) error {
		var err error
		unchanged, err = e.applier.Unchanged(ctx, c.PgConn(), tg.Changes)
		if err != nil {
			return fmt.Errorf("replica: compare %s: %w", r.commitID, err)
		}
		return nil
	}); err != nil {
		return r, err
	}
	ctg, changed := withoutUnchanged(tg, unchanged)
	if !changed {
		// The commit leaves every row's content as it was: apply it, advance
		// past it, derive nothing (#239).
		e.log.Debug("replica: commit leaves content unchanged, no events", "commit_id", r.commitID,
			"changes", len(tg.Changes))
		e.withoutTruncates(tg) // only for its warning about a TRUNCATE
		if err := tx.Raw(func(c *pgx.Conn) error {
			if err := e.applier.Apply(ctx, c.PgConn(), tg.Changes); err != nil {
				return fmt.Errorf("replica: apply %s: %w", r.commitID, err)
			}
			return nil
		}); err != nil {
			return r, err
		}
		r.applyEnd = time.Now()
		if h := e.cfg.Hooks.AfterApply; h != nil {
			if err := h(tg.CommitLSN); err != nil {
				return r, err
			}
		}
		r.deriveEnd = r.applyEnd
		return r, nil
	}
	dtg := e.withoutTruncates(ctg)
	for i, s := range e.cfg.Streams {
		d, err := s.Deriver.Resolve(ctx, read, dtg)
		if err != nil {
			return r, fmt.Errorf("replica: resolve %s at %s: %w", s.Name, r.commitID, err)
		}
		derivations[i] = d
	}
	if err := tx.Raw(func(c *pgx.Conn) error {
		if err := e.applier.Apply(ctx, c.PgConn(), tg.Changes); err != nil {
			return fmt.Errorf("replica: apply %s: %w", r.commitID, err)
		}
		return nil
	}); err != nil {
		return r, err
	}
	r.applyEnd = time.Now()
	if h := e.cfg.Hooks.AfterApply; h != nil {
		if err := h(tg.CommitLSN); err != nil {
			return r, err
		}
	}
	// One memo per commit, around the Derive calls only: it is installed after
	// the apply, so it never holds a pre-commit read (CommitMemo).
	dctx := WithCommitMemo(ctx)
	for i, s := range e.cfg.Streams {
		if derivations[i] == nil {
			continue
		}
		evs, err := derivations[i].Derive(dctx, read)
		if err != nil {
			return r, fmt.Errorf("replica: derive %s at %s: %w", s.Name, r.commitID, err)
		}
		changesRegistrations := false
		if rc, ok := derivations[i].(RegistrationChanger); ok {
			changesRegistrations = rc.ChangesRegistrations()
		}
		for seq, ev := range evs {
			payload, err := event.Encode(ev)
			if err != nil {
				return r, fmt.Errorf("replica: encode %s event %d at %s: %w", s.Name, seq, r.commitID, err)
			}
			out.Queue(`INSERT INTO `+outboxTable+` (stream, lsn, seq, commit_id, payload, changes_registrations)
				VALUES ($1, $2::pg_lsn, $3, $4, $5, $6)`, s.Name, tg.CommitLSN.String(), seq, r.commitID, payload, changesRegistrations)
		}
		r.written[s.Name] = len(evs)
	}
	r.deriveEnd = time.Now()
	return r, nil
}

// reads returns where derivation reads for one commit: the replica
// transaction, or with SOURCE_CONTENT_READ=live a read-only transaction on
// the primary that done ends.
func (e *Engine) reads(ctx context.Context, tx *Tx) (pgq.Querier, func(), error) {
	if e.cfg.Live == nil {
		return pgq.SQLTx{Tx: tx.SQL()}, func() {}, nil
	}
	ltx, err := e.cfg.Live.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("replica: begin live read on the primary: %w", err)
	}
	return pgq.SQLTx{Tx: ltx}, func() { _ = ltx.Rollback() }, nil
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

// withoutTruncates returns tg without its TRUNCATE changes, for the
// derivers. A TRUNCATE carries no rows, so there is nothing to derive an
// event from (no identifier, no element), and the derivers' row-based
// resolution would fail on it — on every redelivery. The apply still
// empties the tables; the change produces no events, which is logged.
func (e *Engine) withoutTruncates(tg cdc.TxGroup) cdc.TxGroup {
	var truncated []string
	for _, ch := range tg.Changes {
		if ch.Type == cdc.Truncate {
			truncated = append(truncated, ch.Table)
		}
	}
	if len(truncated) == 0 {
		return tg
	}
	e.log.Warn("replica: TRUNCATE on the primary produces no events; the replica's tables are emptied",
		"commit_id", cdc.CommitIDFromLSN(tg.CommitLSN), "tables", truncated)
	out := tg
	out.Changes = make([]cdc.Change, 0, len(tg.Changes)-len(truncated))
	out.Tables = make(map[string]bool, len(tg.Tables))
	for _, ch := range tg.Changes {
		if ch.Type != cdc.Truncate {
			out.Changes = append(out.Changes, ch)
			out.Tables[ch.Table] = true
		}
	}
	return out
}
