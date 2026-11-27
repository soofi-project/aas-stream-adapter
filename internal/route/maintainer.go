package route

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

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

// defaultSeedReadTimeout bounds one SeedReader call, used when
// SeedReadTimeout is zero. applyCache runs inline in Run's loop, so an
// unbounded read would stall every subsequent stream item behind it.
const defaultSeedReadTimeout = 5 * time.Second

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
	// Cache, when set, is kept current alongside Index from the same
	// whole-document stream events (see Maintainer.applyCache) -- the
	// materialized observed-subtree cache PerspectiveObservable's
	// relChangeBelow case reads from. nil disables it: translateObservable
	// falls back to today's changed-child-only payload.
	Cache *ObservedCache
	// Applied, when set, is advanced with a commit's CommitID once every item
	// of the commit has been applied (on the item with MoreInCommit false, or
	// on the next commit's first item when a source moved on without marking
	// the end; before the checkpoint Store call and before the commit's
	// deletes are removed) — the happens-before signal a BasicEventElementRouter.Barrier
	// waits on, closing the create/update direction of the Maintainer/Pipeline
	// race. Advancing on an earlier item of a multi-item commit would let the
	// Pipeline route the commit's later creates against registrations not yet
	// applied. It is advanced unconditionally, including for items whose Event
	// is nil, so a quiet period of unrelated changes never stalls a waiter on
	// some other submodel. nil disables the barrier: no behavior change.
	Applied *Watermark
	// SeedReader, when set, fetches a submodel's current committed document by
	// ID for Maintainer.applyCache's cross-submodel seed-read: when a
	// BasicEventElement newly registered/re-registered in a just-changed
	// submodel observes a *different* target the Cache has no entry for yet,
	// this is called once to seed that entry -- neither the startup scan nor a
	// prior live-stream event can already cover a target that only just
	// became relevant. Not used for same-submodel observations (already
	// covered by RefreshSubmodel on the changed submodel's own event) or for
	// AAS-kind observations (never cached). nil disables seeding: a
	// cross-submodel target stays cache-missing until (if ever) its own
	// SmCreated/SmUpdated arrives -- the same "nil disables it" convention as
	// Applied/PipelineRouted/Cache. Only consulted when Cache is also non-nil.
	SeedReader func(ctx context.Context, submodelID string) (aastypes.ISubmodel, error)
	// SeedReadTimeout bounds one SeedReader call. Zero uses
	// defaultSeedReadTimeout.
	SeedReadTimeout time.Duration
	// PipelineRouted, when set, is awaited before Index.Apply removes a
	// deleted submodel's registrations (SmDeleted): the removal is deferred
	// to the end of the commit and until PipelineRouted proves the pipeline
	// has routed the whole commit, so a Route call for any item of that commit
	// still finds the registrations — closing the delete direction of the
	// Maintainer/Pipeline race (see flushCommit). Bounded by
	// DeleteBarrierTimeout; on timeout the removal proceeds anyway (logged,
	// counted) rather than blocking forever — the same
	// proceed-on-timeout policy as the create/update barrier. nil disables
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
// The index is always rebuilt by a fresh scan; the persisted checkpoint only
// widens the replay window back to before the downtime. Replayed events
// overlap with the scan result, which is harmless: index updates are
// idempotent full-document upserts.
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

	// seedAttempted marks a cross-submodel target whose SeedReader call has
	// already failed once, so seedCrossSubmodelTargets does not retry it on
	// every later write to a submodel that still declares a registration for
	// it -- without this, a permanently-dangling registration (target never
	// created) would reintroduce a per-write read cost, exactly the
	// per-registration-event-only contract this exists to hold. Only ever set
	// on failure, never on success: a
	// successful seed leaves the target unmarked, so a *new* registration path
	// added on the same already-seeded target later is still a fresh
	// Cache.Get miss and still gets its own seed read (see
	// seedCrossSubmodelTargets). Only touched from applyCache, which only
	// ever runs on Run's single loop goroutine — no mutex needed.
	seedAttempted map[string]struct{}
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
	return &Maintainer{cfg: cfg, ready: make(chan struct{}), seedAttempted: make(map[string]struct{})}, nil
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
	log.Info("route: index built from scan",
		"source", m.cfg.Source.Name(),
		"registrations", m.cfg.Index.Size(),
	)

	// Seed the Applied watermark with the position the scan itself already
	// reflects: without this, a Pipeline event whose commit
	// predates the scan would block until the Maintainer's own stream
	// replays that exact commit, which it never will on a quiet collection
	// — the just-built index already accounts for it. A scanner that cannot
	// report a seed (scanner.CommitIDCapturer unimplemented, or "" result)
	// leaves the watermark unseeded — the barrier then only relies on the
	// stream loop below, same as before this seeding existed.
	if m.cfg.Applied != nil {
		if capturer, ok := m.cfg.Scanner.(scanner.CommitIDCapturer); ok {
			if seed := capturer.LastScanCommitID(); seed != "" {
				m.cfg.Applied.Advance(seed)
			}
		}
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
		case item.Event == nil:
			log.Warn("route: stream item with nil event, skipping")
		case m.defersDelete(item.Event):
			pending.add(item.CommitID, item.Event)
		default:
			pending.supersede(item.Event)
			m.cfg.Index.Apply(item.Event)
			if m.cfg.Cache != nil {
				m.applyCache(ctx, item.Event)
			}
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

// applyCache keeps Cache current alongside Index.Apply, on the identical
// commit sequence: RefreshSubmodel on SmCreated/SmUpdated (using the
// already-applied Index.LookupSubmodel so newly-discovered registrations are
// reflected), RemoveTarget on SmDeleted. Every other event type is a no-op --
// the cache has nothing to learn from an SME-level event, since the Maintainer
// only ever sees whole-document events (WholeEntityEvents).
func (m *Maintainer) applyCache(ctx context.Context, ev event.Event) {
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil || sme.Submodel == nil {
		return
	}
	submodelID := sme.Submodel.ID()
	switch sme.Type {
	case event.SmCreated, event.SmUpdated:
		regs := m.cfg.Index.LookupSubmodel(submodelID)
		m.cfg.Cache.RefreshSubmodel(submodelID, sme.Submodel, regs)
		// submodelID just proved it is readable, so any earlier failed seed
		// attempt against it (as someone else's cross-submodel target) is
		// stale -- clearing it lets a registration path added after this
		// event still get its own seed read instead of being permanently
		// suppressed by a failure that predates the target's first
		// appearance.
		delete(m.seedAttempted, submodelID)
		m.seedCrossSubmodelTargets(ctx, submodelID, sme.Submodel)
	case event.SmDeleted:
		m.cfg.Cache.RemoveTarget(submodelID)
	}
}

// seedCrossSubmodelTargets issues one explicit read per newly-relevant
// cross-submodel observed target declared in sm (submodelID's own document):
// a registration whose ObservedTargetID differs from submodelID and whose
// Cache key is still a miss after the same-submodel RefreshSubmodel call
// above. Same-submodel observations are already covered by that call;
// AAS-kind (and any other unroutable-kind) registrations are never cached and
// are skipped, since a read for them would be doomed and would reintroduce a
// per-write cost on every change to submodelID. A no-op when SeedReader is
// unset: a cross-submodel target then simply stays cache-missing, the
// behavior before this method existed.
//
// The reads themselves run concurrently, one goroutine per distinct target:
// this is the single ingestion goroutine driving Maintainer.Run, and one
// document can newly reference several targets at once, so serializing the
// reads would stall Index/Cache freshness for every submodel — not just the
// ones being seeded — for up to len(targets) × SeedReadTimeout on a single
// commit. m.seedAttempted and m.cfg.Cache are both only touched after every
// read has returned (back on this goroutine), so no concurrent access to
// either is introduced; SeedReader implementations read through a
// connection pool and are safe for concurrent use.
func (m *Maintainer) seedCrossSubmodelTargets(ctx context.Context, submodelID string, sm aastypes.ISubmodel) {
	if m.cfg.SeedReader == nil {
		return
	}
	seeded := make(map[string]bool)
	var targets []string
	for _, reg := range DiscoverFromSubmodel(sm) {
		if unroutableObservedKind(reg.ObservedKind) || reg.ObservedTargetID == "" || reg.ObservedTargetID == submodelID {
			continue
		}
		if seeded[reg.ObservedTargetID] {
			continue
		}
		if _, attempted := m.seedAttempted[reg.ObservedTargetID]; attempted {
			continue
		}
		if _, ok := m.cfg.Cache.Get(reg.ObservedKind, reg.ObservedTargetID, reg.ObservedIDShortPath); ok {
			continue
		}
		seeded[reg.ObservedTargetID] = true
		targets = append(targets, reg.ObservedTargetID)
	}
	if len(targets) == 0 {
		return
	}

	timeout := m.cfg.SeedReadTimeout
	if timeout <= 0 {
		timeout = defaultSeedReadTimeout
	}

	type seedResult struct {
		targetID string
		sm       aastypes.ISubmodel
		err      error
	}
	results := make([]seedResult, len(targets))
	var wg sync.WaitGroup
	for i, targetID := range targets {
		wg.Add(1)
		go func(i int, targetID string) {
			defer wg.Done()
			readCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			sm, err := m.cfg.SeedReader(readCtx, targetID)
			results[i] = seedResult{targetID: targetID, sm: sm, err: err}
		}(i, targetID)
	}
	wg.Wait()

	for _, res := range results {
		if res.err != nil {
			m.cfg.Logger.Warn("route: cross-submodel seed read failed",
				"target_id", res.targetID, "containing_submodel_id", submodelID, "error", res.err)
			m.seedAttempted[res.targetID] = struct{}{}
			continue
		}
		m.cfg.Cache.RefreshSubmodel(res.targetID, res.sm, m.cfg.Index.LookupSubmodel(res.targetID))
	}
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
		if m.cfg.Cache != nil {
			m.applyCache(ctx, ev)
		}
	}
	*pending = commitDeletes{}
	return nil
}

// awaitPipelineRouted waits until PipelineRouted has passed commitID. On ctx
// cancellation the error propagates so Run exits; on ErrWatermarkTimeout the
// removal proceeds anyway after logging a warning and incrementing
// deleteBarrierTimeouts, mirroring BasicEventElementRouter.Await's own
// proceed-on-timeout policy.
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
