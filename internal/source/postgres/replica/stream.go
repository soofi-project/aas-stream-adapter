package replica

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// StreamSource drains one outbox stream into the mirror pipeline.
//
// The outbox is the authority on what is undelivered; the pipeline's
// checkpoint store only mirrors how far the drain got:
//
//   - Start(from) emits the stream's rows behind from, in (lsn, seq) order.
//     from == nil means "from the first remaining row", not "live tail": the
//     rows are undelivered by construction.
//   - ConfirmCheckpoint(cp) deletes the rows up to cp. It is called only
//     after the store succeeded, so the store can never be behind a deleted
//     row. A store ahead of the outbox is harmless (the drain starts at the
//     next existing row); a lost store re-delivers what remains, which only
//     produces duplicates. The delete runs behind the confirm, coalesced:
//     the pipeline confirms every event, and a DELETE per event would cap
//     the drain at the replica's round-trip rate. Rows a crash leaves
//     undeleted are behind the stored checkpoint and go on the next Start.
//
// The drain is woken in-process by the engine right after a replica commit;
// a slow fallback poll covers a missed wake-up and is never on the latency
// path.
type StreamSource struct {
	engine  *Engine
	pool    *pgxpool.Pool
	stream  string
	metrics measure.Recorder
	log     *slog.Logger

	// FallbackPoll bounds how long a row can wait if a wake-up was lost.
	FallbackPoll time.Duration
	// BatchSize is how many rows one read delivers. The read fetches one row
	// more to see whether the last delivered row ends its commit.
	BatchSize int
	// readRows is a test seam for read; nil uses read.
	readRows func(ctx context.Context, pos position, limit int) ([]outboxRow, error)

	// confirmed is the highest confirmed position not yet deleted;
	// toDelete wakes the deleter.
	confirmMu sync.Mutex
	confirmed *position
	toDelete  chan struct{}

	// generation is the replica's seed generation, stamped on every
	// checkpoint the drain hands out.
	generation pglogrepl.LSN
	// stopped ends the deleter before the process closes the pool.
	stopOnce sync.Once
	stopped  chan struct{}
}

// Stop ends the source's background work. The process calls it before
// closing the replica pool; rows confirmed but not yet deleted are behind
// the stored checkpoint and go on the next Start.
func (s *StreamSource) Stop() { s.stopOnce.Do(func() { close(s.stopped) }) }

// NewStreamSource returns the drain of stream. pool is the replica pool.
func NewStreamSource(e *Engine, pool *pgxpool.Pool, stream string, metrics measure.Recorder, log *slog.Logger) *StreamSource {
	if log == nil {
		log = slog.Default()
	}
	return &StreamSource{
		engine: e, pool: pool, stream: stream, metrics: metrics, log: log,
		FallbackPoll: 5 * time.Second, BatchSize: 256,
		toDelete: make(chan struct{}, 1),
		stopped:  make(chan struct{}),
	}
}

// Name implements mirror.SourceAdapter.
func (s *StreamSource) Name() string { return "postgres-replica-" + s.stream }

// OnReady implements ready.Notifier. The slot exists once Prepare returned,
// which is before any StreamSource is built: nothing committed from here on
// can be missed.
func (s *StreamSource) OnReady(fn func()) { fn() }

// position is a drain position: the last delivered row.
type position struct {
	lsn pglogrepl.LSN
	seq int32
}

// first is "before every row".
var first = position{lsn: 0, seq: -1}

// EncodeCheckpoint returns the checkpoint for the row (lsn, seq) of the
// replica seeded at generation: eight bytes LSN, four bytes sequence, eight
// bytes generation, big-endian. A generation of 0 gives the 12-byte form
// without one.
func EncodeCheckpoint(lsn pglogrepl.LSN, seq int32, generation pglogrepl.LSN) mirror.Checkpoint {
	n := 20
	if generation == 0 {
		n = 12
	}
	b := make([]byte, n)
	binary.BigEndian.PutUint64(b, uint64(lsn))
	binary.BigEndian.PutUint32(b[8:], uint32(seq))
	if generation != 0 {
		binary.BigEndian.PutUint64(b[12:], uint64(generation))
	}
	return b
}

// checkpointGeneration returns the seed generation a checkpoint carries, and
// whether it carries one.
func checkpointGeneration(cp mirror.Checkpoint) (pglogrepl.LSN, bool) {
	if len(cp) != 20 {
		return 0, false
	}
	return pglogrepl.LSN(binary.BigEndian.Uint64(cp[12:])), true
}

func decodeCheckpoint(cp mirror.Checkpoint) (position, error) {
	switch len(cp) {
	case 0:
		return first, nil
	case 8:
		// A bare commit LSN: the bridge maintainer's scan position, or a
		// checkpoint the pre-replica adapter stored. Both mean "everything
		// up to and including this commit is accounted for", which in outbox
		// terms is the position after the commit's last row.
		return position{lsn: pglogrepl.LSN(binary.BigEndian.Uint64(cp)), seq: math.MaxInt32}, nil
	case 12, 20:
		return position{
			lsn: pglogrepl.LSN(binary.BigEndian.Uint64(cp)),
			seq: int32(binary.BigEndian.Uint32(cp[8:])),
		}, nil
	default:
		return position{}, fmt.Errorf("replica: checkpoint of %d bytes is not an outbox position", len(cp))
	}
}

// Start implements mirror.SourceAdapter.
func (s *StreamSource) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	pos, err := decodeCheckpoint(from)
	if err != nil {
		return nil, err
	}
	// The caller resumes behind from, so everything up to it is accounted
	// for. Rows there are deleted now: a resume point ahead of the stream's
	// remaining rows (the bridge maintainer's scan position) would otherwise
	// leave them behind for good, since only delivered rows are confirmed.
	gen, err := readSeedGeneration(ctx, s.pool)
	if err != nil {
		return nil, err
	}
	s.generation = gen
	if g, ok := checkpointGeneration(from); ok && g != gen {
		// Drained from a replica of another seed: its positions say nothing
		// about this outbox, whose rows were all written after the seed.
		s.log.Warn("replica: the stored checkpoint is from before a re-seed; draining from the first remaining row",
			"stream", s.stream, "checkpoint_generation", g, "replica_generation", gen)
		pos, from = first, nil
	}
	if len(from) == 12 && pos.lsn > s.engine.Applied() {
		// Every outbox row is at or below the replica's position, so a
		// position past it was not drained from this replica: it is the
		// stored checkpoint of one that was re-seeded, possibly from another
		// cluster. Honouring it would delete and skip new rows below it.
		s.log.Warn("replica: the stored checkpoint is ahead of the replica, so it is from before a re-seed; "+
			"draining from the first remaining row", "stream", s.stream,
			"checkpoint_lsn", pos.lsn, "replica_lsn", s.engine.Applied())
		pos, from = first, nil
	}
	if from != nil {
		s.deleteUpTo(ctx, pos)
	}
	// Subscribe before the first read, so a commit that lands between the
	// read and the wait still wakes the drain.
	wake := s.engine.subscribe(s.stream)
	out := make(chan mirror.StreamItem)
	go s.deleter(ctx)
	go func() {
		defer close(out)
		if err := s.drain(ctx, pos, wake, out); err != nil && ctx.Err() == nil {
			s.log.Error("replica: drain stopped", "stream", s.stream, "error", err)
		}
	}()
	return out, nil
}

type outboxRow struct {
	lsn      pglogrepl.LSN
	seq      int32
	commitID string
	payload  []byte
	// changesRegistrations is the commit's RegistrationChanger answer.
	changesRegistrations bool
}

func (s *StreamSource) drain(ctx context.Context, pos position, wake <-chan struct{}, out chan<- mirror.StreamItem) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	readRows := s.readRows
	if readRows == nil {
		readRows = s.read
	}
	for {
		// One row past the batch tells whether the batch's last row ends its
		// commit. The extra row is not delivered here: the next read starts
		// behind the last delivered row and fetches it again.
		rows, err := readRows(ctx, pos, s.BatchSize+1)
		if err != nil {
			return err
		}
		full := len(rows) > s.BatchSize
		batch := rows
		if full {
			batch = rows[:s.BatchSize]
		}
		// The read's ORDER BY is what keeps the outbox in (lsn, seq) order.
		// A read that is not in that order is refused before any of its rows
		// is delivered: once a later row went out, its confirmed checkpoint
		// lets the deleter remove the earlier rows, and the next read starts
		// behind it, so they would never be delivered.
		if err := inOrder(pos, rows); err != nil {
			return fmt.Errorf("replica: outbox %s: %w", s.stream, err)
		}
		for i, r := range batch {
			ev, err := event.Decode(r.payload)
			if err != nil {
				return fmt.Errorf("replica: outbox row (%s, %s, %d): %w", s.stream, r.lsn, r.seq, err)
			}
			s.recordDrain(r)
			item := mirror.StreamItem{
				Event:      ev,
				Checkpoint: EncodeCheckpoint(r.lsn, r.seq, s.generation),
				CommitID:   r.commitID,
				// The engine writes all outbox rows of a commit in one
				// transaction, so they become visible together: when the
				// read holds no further row of this LSN, none will follow.
				MoreInCommit:         i+1 < len(rows) && rows[i+1].lsn == r.lsn,
				ChangesRegistrations: r.changesRegistrations,
			}
			select {
			case out <- item:
			case <-ctx.Done():
				return ctx.Err()
			}
			pos = position{lsn: r.lsn, seq: r.seq}
		}
		if full {
			continue
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(s.FallbackPoll)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-timer.C:
		}
	}
}

func (s *StreamSource) read(ctx context.Context, pos position, limit int) ([]outboxRow, error) {
	// The text form of lsn gets a name of its own: ORDER BY binds a bare name
	// to an output column first, and as "lsn" it would sort by text, which
	// puts 0/10000000 before 0/FFFFFFF.
	rows, err := s.pool.Query(ctx, `
		SELECT lsn::text AS lsn_text, seq, commit_id, payload, changes_registrations FROM `+outboxTable+`
		WHERE stream = $1 AND (lsn, seq) > ($2::pg_lsn, $3)
		ORDER BY lsn, seq LIMIT $4`, s.stream, pos.lsn.String(), pos.seq, limit)
	if err != nil {
		return nil, fmt.Errorf("replica: read outbox %s: %w", s.stream, err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		var lsn string
		if err := rows.Scan(&lsn, &r.seq, &r.commitID, &r.payload, &r.changesRegistrations); err != nil {
			return nil, fmt.Errorf("replica: scan outbox %s: %w", s.stream, err)
		}
		if r.lsn, err = pglogrepl.ParseLSN(lsn); err != nil {
			return nil, fmt.Errorf("replica: outbox %s lsn %q: %w", s.stream, lsn, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ConfirmCheckpoint implements mirror.CheckpointConfirmer: the rows up to cp
// are delivered and stored, and are deleted.
func (s *StreamSource) ConfirmCheckpoint(cp mirror.Checkpoint) {
	pos, err := decodeCheckpoint(cp)
	if err != nil {
		s.log.Warn("replica: confirm: undecodable checkpoint", "stream", s.stream, "error", err)
		return
	}
	s.confirmMu.Lock()
	if s.confirmed == nil || pos.after(*s.confirmed) {
		s.confirmed = &pos
	}
	s.confirmMu.Unlock()
	select {
	case s.toDelete <- struct{}{}:
	default:
	}
}

// deleter deletes confirmed rows until ctx ends. Confirms arriving while a
// DELETE runs coalesce into the next one.
func (s *StreamSource) deleter(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopped:
			return
		case <-s.toDelete:
		}
		s.confirmMu.Lock()
		pos := s.confirmed
		s.confirmed = nil
		s.confirmMu.Unlock()
		if pos != nil {
			s.deleteUpTo(ctx, *pos)
		}
	}
}

// inOrder reports an error unless rows, the look-ahead row included, lie
// strictly after pos and after each other.
func inOrder(pos position, rows []outboxRow) error {
	for _, r := range rows {
		at := position{lsn: r.lsn, seq: r.seq}
		if !at.after(pos) {
			return fmt.Errorf("read row (%s, %d) at or before row (%s, %d): the read is not in (lsn, seq) order",
				r.lsn, r.seq, pos.lsn, pos.seq)
		}
		pos = at
	}
	return nil
}

func (p position) after(q position) bool {
	return p.lsn > q.lsn || (p.lsn == q.lsn && p.seq > q.seq)
}

func (s *StreamSource) deleteUpTo(ctx context.Context, pos position) {
	if _, err := s.pool.Exec(ctx, `
		DELETE FROM `+outboxTable+` WHERE stream = $1 AND (lsn, seq) <= ($2::pg_lsn, $3)`,
		s.stream, pos.lsn.String(), pos.seq); err != nil && ctx.Err() == nil {
		// Not fatal: the rows are accounted for, a later confirm deletes them.
		s.log.Warn("replica: delete drained outbox rows", "stream", s.stream, "error", err)
	}
}

// recordDrain records the drain span for a commit's first event: from the
// replica commit to the hand-off. Only for commits this process committed
// itself; after a restart there is no commit instant to measure from.
func (s *StreamSource) recordDrain(r outboxRow) {
	if s.metrics == nil || r.seq != 0 {
		return
	}
	at, ok := s.engine.committedAt(r.lsn)
	if !ok {
		return
	}
	s.metrics.RecordSpan(measure.Span{
		Name: measure.SpanDrain, Source: SourceName, CommitID: r.commitID,
		Begin: at, End: time.Now(),
	})
}

// commitTimes remembers recent replica commit instants for the drain span.
type commitTimes struct {
	mu   sync.Mutex
	at   map[pglogrepl.LSN]time.Time
	fifo []pglogrepl.LSN
}

const commitTimesKept = 4096

func (c *commitTimes) put(lsn pglogrepl.LSN, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.at == nil {
		c.at = make(map[pglogrepl.LSN]time.Time)
	}
	c.at[lsn] = t
	c.fifo = append(c.fifo, lsn)
	if len(c.fifo) > commitTimesKept {
		delete(c.at, c.fifo[0])
		c.fifo = c.fifo[1:]
	}
}

func (c *commitTimes) get(lsn pglogrepl.LSN) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.at[lsn]
	return t, ok
}
