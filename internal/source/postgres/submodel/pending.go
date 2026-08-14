package submodel

import (
	"sync"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/identity"
)

// The staging overlay keeps the identity index from running ahead of the
// resume point.
//
// The index is correct only while it holds the state as of *before* the
// transaction being resolved. Writing it right after a transaction's events are
// emitted gives that in steady state, but not across a crash: the event
// checkpoint becomes durable later, in the broker, so the index is structurally
// one transaction ahead of the position a restart resumes from. A process that
// dies in between resumes at a transaction the index has already applied — and
// the replayed event is then addressed as of after its own commit, which is the
// exact defect the index exists to remove, merely rarer.
//
// So a transaction's index updates are staged in memory when its events are
// emitted and written to bbolt only once its checkpoint is confirmed durable
// (mirror.CheckpointConfirmer). Reads consult the overlay first and fall
// through to bbolt, so the staged state is visible to the transactions that
// follow exactly as if it had been written. After a crash the overlay is simply
// gone, which leaves index position and resume point level with each other —
// the invariant, with no recovery path to get wrong.
//
// No undo journal is needed to achieve that, and no unbounded buffer either:
// the pipeline is strictly sequential over an unbuffered channel, so at most
// one transaction is unconfirmed at any time.
//
// That same sequentiality bounds the throughput. The flush below batches every
// staged transaction up to the confirmed watermark into one store transaction,
// but a batch can only form while more than one transaction is unconfirmed —
// which the sequential pipeline never allows. In practice the batch is one
// transaction, so the cost is one fsync per source transaction, paid on the
// pipeline's own goroutine and waited out by the next transaction's handoff.
// Measured on the ordering harness that ceiling is roughly 170 commits/s; the
// span decomposition shows it as handoff, since the flush runs in
// ConfirmCheckpoint, after the store span has ended.
//
// This is deliberate and not a defect to route around. Making the flush
// asynchronous would buy throughput only under a commit rate that saturates
// the pipeline, and would cost the invariant its simplicity: the replication
// slot may not advance past an unflushed index, so a background flusher would
// have to own ConfirmLSN, bound its own memory and re-order the error path.
// Under sparse load each transaction pays its fsync with nothing queued behind
// it, and no backlog forms.

// op is one recorded index mutation. Staging records the calls the maintenance
// code makes; the flush replays them verbatim against the store's Writer, so
// there is one implementation of what a WAL change means for the index rather
// than a recording half and an applying half that can drift.
type op func(identity.Mutator) error

// elementEntry is an overlay element record. deleted marks a tombstone: the
// transaction removed the element, so a lookup must answer "absent" rather than
// fall through to the older state still in bbolt.
type elementEntry struct {
	value   identity.Element
	deleted bool
}

// stringEntry is the same for the path and submodel buckets.
type stringEntry struct {
	value   string
	deleted bool
}

// pendingTx is one staged source transaction: the ops to replay, in order, plus
// maps for O(1) lookups while it is unconfirmed.
type pendingTx struct {
	commitLSN pglogrepl.LSN
	ops       []op

	elements  map[int64]elementEntry
	paths     map[int64]stringEntry
	submodels map[int64]stringEntry
}

func newPendingTx(commitLSN pglogrepl.LSN) *pendingTx {
	return &pendingTx{
		commitLSN: commitLSN,
		elements:  make(map[int64]elementEntry),
		paths:     make(map[int64]stringEntry),
		submodels: make(map[int64]stringEntry),
	}
}

// pendingTx is the recorder handed to the maintenance functions. The methods
// never fail — recording is a map write and an append — but they keep the
// identity.Mutator signature so the same code can drive a real Writer.
var _ identity.Mutator = (*pendingTx)(nil)

func (p *pendingTx) PutElement(id int64, e identity.Element) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.PutElement(id, e) })
	p.elements[id] = elementEntry{value: e}
	return nil
}

func (p *pendingTx) DeleteElement(id int64) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.DeleteElement(id) })
	p.elements[id] = elementEntry{deleted: true}
	return nil
}

func (p *pendingTx) PutElementPath(rootID int64, path string) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.PutElementPath(rootID, path) })
	p.paths[rootID] = stringEntry{value: path}
	return nil
}

func (p *pendingTx) DeleteElementPath(rootID int64) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.DeleteElementPath(rootID) })
	p.paths[rootID] = stringEntry{deleted: true}
	return nil
}

func (p *pendingTx) PutSubmodel(surrogate int64, identifier string) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.PutSubmodel(surrogate, identifier) })
	p.submodels[surrogate] = stringEntry{value: identifier}
	return nil
}

func (p *pendingTx) DeleteSubmodel(surrogate int64) error {
	p.ops = append(p.ops, func(m identity.Mutator) error { return m.DeleteSubmodel(surrogate) })
	p.submodels[surrogate] = stringEntry{deleted: true}
	return nil
}

// pendingIndex holds the staged transactions in commit order.
//
// The mutex is not decorative: staging happens on the WAL stream goroutine and
// confirmation on mirror.Run's, and the two run concurrently — the stream
// continues as soon as an item is accepted, while Run is still publishing it.
type pendingIndex struct {
	mu  sync.Mutex
	txs []*pendingTx

	// confirmed is the highest checkpoint reported durable. It is a watermark
	// rather than a "flush now" trigger because the two goroutines above have
	// no fixed order: Run can confirm a transaction's checkpoint before the
	// stream goroutine has finished staging that same transaction. Recording
	// the watermark makes both orders converge — whichever runs second flushes.
	confirmed pglogrepl.LSN
}

// stage records the index updates of one source transaction without writing
// them, then writes out whatever the confirmed watermark already covers.
//
// It must be called only after the transaction's events have been emitted: the
// transaction resolves against the state before itself (its own values come
// from its WAL tuples), and staging earlier would hand it its own deltas.
func (p *pendingIndex) stage(tg cdc.TxGroup, store *identity.Store) error {
	tx := newPendingTx(tg.CommitLSN)
	for _, c := range tg.Changes {
		var err error
		switch c.Table {
		case "submodel":
			err = applySubmodelChange(tx, c)
		case "submodel_element":
			err = applyElementChange(tx, c)
		}
		if err != nil {
			return err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.txs = append(p.txs, tx)
	return p.flushLocked(store)
}

// confirm raises the durable watermark to lsn and writes out every staged
// transaction it now covers.
func (p *pendingIndex) confirm(lsn pglogrepl.LSN, store *identity.Store) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if lsn > p.confirmed {
		p.confirmed = lsn
	}
	return p.flushLocked(store)
}

// flushLocked writes the staged transactions up to the confirmed watermark into
// one store transaction, together with the position of the last of them.
//
// The lock is held across the bbolt write rather than released for it. Entries
// stay readable from the overlay until they are durable, so a lookup racing the
// flush sees the same answer either way; the cost is that a concurrent lookup
// waits out one fsync. Note that the batch is one transaction in the steady
// state — see the staging overview above for why, and why that is accepted.
func (p *pendingIndex) flushLocked(store *identity.Store) error {
	n := 0
	for _, tx := range p.txs {
		if tx.commitLSN > p.confirmed {
			break
		}
		n++
	}
	if n == 0 {
		return nil
	}
	ready := p.txs[:n]
	// The position is the last *fully* flushed commit, never the watermark: the
	// watermark can name a checkpoint carried by a non-final item of a
	// multi-event commit, and claiming that as the index position would vouch
	// for entries that are still staged.
	position := ready[n-1].commitLSN
	if err := store.Apply(func(w *identity.Writer) error {
		for _, tx := range ready {
			for _, o := range tx.ops {
				if err := o(w); err != nil {
					return err
				}
			}
		}
		return w.SetPosition(uint64(position))
	}); err != nil {
		return err
	}
	clear(p.txs[:n])
	p.txs = p.txs[n:]
	return nil
}

// lookupElement answers from the staged transactions, newest first. hit reports
// whether any of them mentions the id at all; tombstone reports that the newest
// mention was a delete, which the caller must treat as "absent" instead of
// falling through to the older state still on disk.
func (p *pendingIndex) lookupElement(id int64) (e identity.Element, hit, tombstone bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.txs) - 1; i >= 0; i-- {
		if entry, ok := p.txs[i].elements[id]; ok {
			return entry.value, true, entry.deleted
		}
	}
	return identity.Element{}, false, false
}

// lookupPath is lookupElement for a root element's idShort path.
func (p *pendingIndex) lookupPath(rootID int64) (path string, hit, tombstone bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.txs) - 1; i >= 0; i-- {
		if entry, ok := p.txs[i].paths[rootID]; ok {
			return entry.value, true, entry.deleted
		}
	}
	return "", false, false
}

// lookupSubmodel is lookupElement for a submodel surrogate's business
// identifier.
func (p *pendingIndex) lookupSubmodel(surrogate int64) (identifier string, hit, tombstone bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.txs) - 1; i >= 0; i-- {
		if entry, ok := p.txs[i].submodels[surrogate]; ok {
			return entry.value, true, entry.deleted
		}
	}
	return "", false, false
}
