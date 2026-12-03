package route

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// ErrStreamEnded is returned by Maintainer.Run when the source's change
// stream terminates without the context being cancelled. The caller should
// treat this as a crash and restart the maintainer, which rescans and
// rebuilds the index (in-process stream resumption is deferred).
var ErrStreamEnded = errors.New("route: source stream ended")

// defaultDeleteBarrierTimeout bounds how long Maintainer.Run defers a
// SmDeleted item's Index.Apply on PipelineRouted before giving up and
// removing the registrations anyway, used when DeleteBarrierTimeout is zero.
// A distinct constant from defaultBarrierTimeout (router.go) so the two
// directions of the race can be tuned independently — a sustained Pipeline
// lag should not silently inherit whatever the create/update timeout happens
// to be tuned to.
const defaultDeleteBarrierTimeout = 5 * time.Second

// MaintainerConfig wires the collaborators of a Maintainer. All fields except
// Logger are required.
type MaintainerConfig struct {
	// Scanner discovers the initial BasicEventElement set and the stream
	// position to continue from. Its resume token must be a []byte in the
	// Source's checkpoint format (see scanner.ResumeToken).
	Scanner scanner.BasicEventElementScanner
	// Source delivers the change stream that keeps the index current.
	Source mirror.SourceAdapter
	// Store persists the latest processed stream position across restarts,
	// e.g. a checkpoint/file.Store.
	Store mirror.CheckpointStore
	// Index is the routing table to build and maintain.
	Index *Index
	// Applied, when set, is advanced with a commit's CommitID once every item
	// of the commit has been applied: on the item with MoreInCommit false,
	// before the checkpoint Store call and before the commit's deletes are
	// removed. A source that moves on to the next commit without marking the
	// end is covered too, later: with deletes pending, Applied advances on
	// the next commit's first item (the deletes must not wait behind it),
	// otherwise at the next commit's end, whose CommitID orders after the
	// unmarked one. No source omits the marker today. This is the
	// happens-before signal a BasicEventElementRouter.Barrier
	// waits on, closing the create/update direction of the Maintainer/Pipeline
	// race. Advancing on an earlier item of a multi-item commit would let the
	// Pipeline route the commit's later creates against registrations not yet
	// applied. It is advanced unconditionally, including for items whose Event
	// is nil, so a quiet period of unrelated changes never stalls a waiter on
	// some other submodel. nil disables the barrier: no behavior change.
	Applied *Watermark
	// PipelineRouted, when set, is awaited before Index.Apply removes a
	// deleted submodel's registrations (SmDeleted): the removal is deferred
	// to the end of the commit and until PipelineRouted proves the pipeline
	// has routed the whole commit, so a Route call for any item of that commit
	// still finds the registrations — closing the delete direction of the
	// Maintainer/Pipeline race (see flushCommit). Bounded by
	// DeleteBarrierTimeout; on timeout the removal proceeds anyway (logged,
	// counted) rather than blocking forever. A delete that carries its prior
	// image no longer needs the wait: the router routes it from the image
	// (BasicEventElementRouter.deleteRegistrations). nil disables
	// this: today's unsynchronized RemoveSubmodel behavior.
	PipelineRouted *Watermark
	// DeleteBarrierTimeout bounds PipelineRouted waits. Zero uses
	// defaultDeleteBarrierTimeout.
	DeleteBarrierTimeout time.Duration
	// Logger defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Maintainer builds the BasicEventElement Index at startup and keeps it
// current from the change stream:
//
//  1. Scan the database → initial registrations + pre-scan stream position.
//  2. Build the index from the scan result.
//  3. Open the change stream from the persisted position (previous run) when
//     one exists, otherwise from the scan position — never from "now", so no
//     change is lost between scan and stream.
//  4. Signal readiness, then apply every stream event to the index and
//     persist its checkpoint.
//
// The index is always rebuilt by a fresh scan. The persisted checkpoint lets
// the source resume where this Maintainer stopped, which may lie before the
// scan. Items whose commit is at or before the scan seed
// (scanner.CommitIDCapturer) are already in the scan: their checkpoints are
// stored, but they are not applied, so the replay cannot set the index back
// to a state older than the scan. Without a seed every item is applied:
// index updates are full-document upserts.
type Maintainer struct {
	cfg   MaintainerConfig
	ready chan struct{}

	// deleteBarrierTimeouts counts PipelineRouted.Await calls that gave up
	// before it was satisfied — the actionable observability signal for this
	// fix: because deferral guarantees the registrations are present for a
	// delete's Route call whenever the wait actually succeeds, a nonzero
	// count is the only case where the original race could still have bitten
	// (sustained Pipeline backpressure beyond the timeout).
	deleteBarrierTimeouts int64
}

// NewMaintainer validates cfg and returns a Maintainer. Run must be called
// (at most once) to start it.
func NewMaintainer(cfg MaintainerConfig) (*Maintainer, error) {
	if cfg.Scanner == nil {
		return nil, errors.New("route: MaintainerConfig.Scanner is required")
	}
	if cfg.Source == nil {
		return nil, errors.New("route: MaintainerConfig.Source is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("route: MaintainerConfig.Store is required")
	}
	if cfg.Index == nil {
		return nil, errors.New("route: MaintainerConfig.Index is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Maintainer{cfg: cfg, ready: make(chan struct{})}, nil
}

// Ready is closed once the index is built from the scan and the change
// stream is open — from then on lookups reflect at least the scanned state.
func (m *Maintainer) Ready() <-chan struct{} { return m.ready }

// DeleteBarrierTimeoutCount returns the number of PipelineRouted.Await calls
// that gave up before it was satisfied. For tests and ops polling only.
func (m *Maintainer) DeleteBarrierTimeoutCount() int64 {
	return atomic.LoadInt64(&m.deleteBarrierTimeouts)
}

// Run executes the scan-then-stream sequence and blocks until ctx is
// cancelled (returns ctx.Err()) or the maintainer fails. It never returns
// nil: a closed stream without cancellation yields ErrStreamEnded so the
// caller restarts and rescans.
func (m *Maintainer) Run(ctx context.Context) error {
	log := m.cfg.Logger

	elems, tok, err := m.cfg.Scanner.Scan(ctx)
	if err != nil {
		return fmt.Errorf("route: scan: %w", err)
	}
	scanCP, err := checkpointFromToken(tok)
	if err != nil {
		return err
	}
	m.cfg.Index.ReplaceAll(elems)

	// Seed the Applied watermark with the position the scan itself already
	// reflects: without this, a Pipeline event whose commit
	// predates the scan would block until the Maintainer's own stream
	// replays that exact commit, which it never will on a quiet collection
	// — the just-built index already accounts for it. A scanner that cannot
	// report a seed (scanner.CommitIDCapturer unimplemented, or "" result)
	// leaves the watermark unseeded — the barrier then only relies on the
	// stream loop below, same as before this seeding existed.
	var seed string
	if m.cfg.Applied != nil {
		if capturer, ok := m.cfg.Scanner.(scanner.CommitIDCapturer); ok {
			if seed = capturer.LastScanCommitID(); seed != "" {
				m.cfg.Applied.Advance(seed)
			}
		}
	}
	log.Info("route: index built from scan",
		"source", m.cfg.Source.Name(),
		"registrations", m.cfg.Index.Size(),
		"scan_commit_id", seed,
	)
	// inScan reports whether an item's commit is at or before the seed, so
	// the scan already reflects it. Such an item comes from replaying the
	// persisted position, which may lie before the scan. Applying it would
	// set the index back to an older state, possibly without a
	// registration, while the seeded barrier already lets the Pipeline route
	// later commits. Its checkpoint is still stored and confirmed.
	inScan := func(commitID string) bool {
		return seed != "" && commitID != "" && m.cfg.Applied.compare(commitID, seed) <= 0
	}

	persisted, err := m.cfg.Store.Load(ctx)
	if err != nil {
		return fmt.Errorf("route: load checkpoint: %w", err)
	}

	from := persisted
	if len(from) == 0 {
		from = scanCP
	}
	items, err := m.cfg.Source.Start(ctx, from)
	if err != nil && len(persisted) > 0 {
		// The persisted token was rejected (e.g. it aged out of the oplog).
		// The scan position is always valid and the index was just rebuilt
		// from that very scan, so falling back loses nothing.
		log.Warn("route: persisted checkpoint rejected, falling back to scan position",
			"source", m.cfg.Source.Name(),
			"error", err,
		)
		items, err = m.cfg.Source.Start(ctx, scanCP)
	}
	if err != nil {
		return fmt.Errorf("route: open change stream: %w", err)
	}

	close(m.ready)

	// Same contract as mirror.Run: a source that keeps state which must not run
	// ahead of the resume point is told when a checkpoint became durable. This
	// loop is a second driver of the very adapters that need it, so leaving the
	// hook out here would leave that state — and the source's log — pinned
	// forever.
	cc, _ := m.cfg.Source.(mirror.CheckpointConfirmer)

	// One commit can arrive as several items sharing a CommitID. Creates and
	// updates are applied as they arrive; deletes wait in pending until the
	// commit's last item (MoreInCommit false), where flushCommit releases
	// Applied and then removes them. Within one commit, routing therefore sees
	// the registrations after the commit's creates and updates, and before
	// its deletes.
	var pending commitDeletes
	for item := range items {
		// A source that moved on to the next commit without marking the end
		// of the previous one must not leave that commit's deletes behind.
		if len(pending.events) > 0 && item.CommitID != pending.commitID {
			if err := m.flushCommit(ctx, pending.commitID, &pending, log); err != nil {
				return err
			}
		}
		switch {
		case item.Event == nil && item.CheckpointOnly:
			// Expected in quiet periods: the position moves, nothing to apply.
		case item.Event == nil:
			log.Warn("route: stream item with nil event, skipping")
		case inScan(item.CommitID):
			// Already in the scan, see inScan.
		case m.defersDelete(item.Event):
			pending.add(item.CommitID, item.Event)
		default:
			pending.supersede(item.Event)
			m.cfg.Index.Apply(item.Event)
		}
		if !item.MoreInCommit {
			if err := m.flushCommit(ctx, item.CommitID, &pending, log); err != nil {
				return err
			}
		}
		// Same contract as mirror.Run for its checkpoint-only items: Store and
		// ConfirmCheckpoint run unconditionally, including for a nil-Event
		// item, so a sustained quiet period (only checkpoint-only items
		// arriving) still advances the persisted checkpoint and confirms a
		// CheckpointConfirmer-backed source instead of pinning both forever.
		if err := m.cfg.Store.Store(ctx, item.Checkpoint); err != nil {
			return fmt.Errorf("route: store checkpoint: %w", err)
		}
		if cc != nil {
			cc.ConfirmCheckpoint(item.Checkpoint)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrStreamEnded
}

// commitDeletes collects the SmDeleted events of the commit in progress whose
// registration removal waits for the commit's end (see flushCommit).
type commitDeletes struct {
	commitID string
	events   []*event.SubmodelEvent
}

func (p *commitDeletes) add(commitID string, ev event.Event) {
	p.commitID = commitID
	p.events = append(p.events, ev.(*event.SubmodelEvent))
}

// supersede drops a pending delete of the submodel ev creates or updates
// later in the same commit: the submodel exists after the commit, so its
// registrations are the ones ev carries, not none.
func (p *commitDeletes) supersede(ev event.Event) {
	id := submodelEventID(ev)
	if id == "" {
		return
	}
	kept := p.events[:0]
	for _, d := range p.events {
		if d.Submodel.ID() != id {
			kept = append(kept, d)
		}
	}
	p.events = kept
}

// submodelEventID is the submodel a SmCreated/SmUpdated/SmDeleted event is
// about, or "" for any other event.
func submodelEventID(ev event.Event) string {
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil || sme.Submodel == nil {
		return ""
	}
	switch sme.Type {
	case event.SmCreated, event.SmUpdated, event.SmDeleted:
		return sme.Submodel.ID()
	}
	return ""
}

// defersDelete reports whether ev is a SmDeleted whose removal must wait for
// the Pipeline to route the commit. Without PipelineRouted nothing is
// deferred (today's unsynchronized behavior), and a SmDeleted without a
// submodel document goes straight to Index.Apply, which logs and drops it.
func (m *Maintainer) defersDelete(ev event.Event) bool {
	if m.cfg.PipelineRouted == nil {
		return false
	}
	sme, ok := ev.(*event.SubmodelEvent)
	return ok && sme != nil && sme.Type == event.SmDeleted && sme.Submodel != nil
}

// flushCommit closes commit commitID. It advances Applied first, so the
// Pipeline can route the commit's creates and updates, and only then waits
// for PipelineRouted before removing the commit's deleted submodels. The
// reverse order would deadlock on a commit that both creates and deletes: the
// Maintainer would wait for the Pipeline to route the commit while the
// Pipeline waits for the Maintainer to apply it.
//
// Waiting for PipelineRouted closes the delete direction of the
// Maintainer/Pipeline race: without it, the Pipeline's Route call for any item
// of the commit could find the deleted submodel's registrations already gone.
// The wait happens only when deletes are pending, so the Maintainer does not
// trail the Pipeline on ordinary commits.
func (m *Maintainer) flushCommit(ctx context.Context, commitID string, pending *commitDeletes, log *slog.Logger) error {
	if m.cfg.Applied != nil {
		m.cfg.Applied.Advance(commitID)
	}
	if len(pending.events) == 0 {
		return nil
	}
	if err := m.awaitPipelineRouted(ctx, commitID, log); err != nil {
		return err
	}
	for _, ev := range pending.events {
		m.cfg.Index.Apply(ev)
	}
	*pending = commitDeletes{}
	return nil
}

// awaitPipelineRouted waits until PipelineRouted has passed commitID. On ctx
// cancellation the error propagates so Run exits; on ErrWatermarkTimeout the
// removal proceeds anyway after logging a warning and incrementing
// deleteBarrierTimeouts.
func (m *Maintainer) awaitPipelineRouted(ctx context.Context, commitID string, log *slog.Logger) error {
	timeout := m.cfg.DeleteBarrierTimeout
	if timeout <= 0 {
		timeout = defaultDeleteBarrierTimeout
	}
	err := m.cfg.PipelineRouted.Await(ctx, commitID, timeout)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrWatermarkTimeout) {
		atomic.AddInt64(&m.deleteBarrierTimeouts, 1)
		log.Warn("route: delete barrier wait timed out, removing registrations without confirmed pipeline routing",
			"commit_id", commitID, "reason", "delete_barrier_timeout")
		return nil
	}
	return err
}

// checkpointFromToken converts a scanner resume token into the source's
// checkpoint format. Only []byte-shaped tokens are accepted: silently falling
// back to a live tail would lose every change that arrived during the scan.
func checkpointFromToken(tok scanner.ResumeToken) (mirror.Checkpoint, error) {
	switch t := tok.(type) {
	case mirror.Checkpoint:
		if len(t) > 0 {
			return t, nil
		}
	case []byte:
		if len(t) > 0 {
			return mirror.Checkpoint(t), nil
		}
	}
	return nil, fmt.Errorf("route: scan resume token is %T, need non-empty []byte in the source's checkpoint format", tok)
}
