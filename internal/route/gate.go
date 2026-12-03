package route

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// ErrBarrierTimeout is returned by BasicEventElementRouter.Await when the
// route index Maintainer has not applied a commit within the barrier bound
// and the held event may depend on that commit's registrations (see
// commitGate.mayChangeRegistrations). mirror.Run then stops before routing,
// publishing or storing the item, so the restart replays it against an
// index built from a fresh scan.
var ErrBarrierTimeout = errors.New("route: registration index did not apply the commit in time")

// defaultBarrierTimeout bounds how long BasicEventElementRouter.Await blocks
// on the Barrier before giving up and letting the pipeline proceed, used
// when BarrierTimeout is zero.
const defaultBarrierTimeout = 5 * time.Second

// commitGate coordinates the submodel pipeline with the route index
// Maintainer, one commit at a time, in both directions of their race:
//
//   - await holds a create or update until the Maintainer has applied the
//     same commit to the Index (the applied watermark), so routing never
//     looks up registrations the commit is still adding.
//   - confirmRouted tells the Maintainer that this pipeline has finished a
//     commit (the routed watermark), so it removes a deleted submodel's
//     registrations only after the delete was routed.
//
// A gate belongs to exactly one pipeline: await records whether it timed out
// and the next Route of the same pipeline consumes that (consumeTimedOut).
// mirror.Run calls Await and Route back-to-back on one goroutine, so this
// needs no further synchronization as long as no two pipelines share a
// router.
type commitGate struct {
	applied *Watermark
	timeout time.Duration
	routed  *Watermark
	// holdElementEvents also holds element events (SmeCreated, SmeUpdated,
	// SmeDeleted). Set for the observable perspective, see gates.
	holdElementEvents bool
	log               *slog.Logger

	timedOut atomic.Bool
	timeouts int64
}

// gates reports whether await holds sme until the applied watermark passed
// its commit.
//
// Creates and updates of a whole submodel are always held: they can add
// registrations. Element events can add or change registrations too: a
// BasicEventElement written into an existing submodel reaches this pipeline
// as an element event, while the Maintainer learns of it from its own
// whole-submodel stream. Routing a later element event before the Maintainer
// applied that commit would miss the new registration and drop the event.
// With holdElementEvents (the observable perspective) every element event
// waits for its own commit. The change perspective holds element events only
// of a commit the source marked as changing registrations
// (mirror.StreamItem.ChangesRegistrations), so ordinary element writes never
// wait. Holding the marked commit is enough across commits as well: the
// pipeline routes in order, so the next commit is routed after the Maintainer
// applied the marked one. An element delete of a marked commit is held too,
// so it routes against the registrations after the commit, as in the
// observable perspective: a commit that removes a BasicEventElement together
// with the element it observes emits no delete for it. Submodel deletes are
// never held: their direction is closed on the Maintainer side
// (MaintainerConfig.PipelineRouted).
func (g *commitGate) gates(sme *event.SubmodelEvent, changesRegistrations bool) bool {
	switch sme.Type {
	case event.SmCreated, event.SmUpdated:
		return true
	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		return g.holdElementEvents || changesRegistrations
	}
	return false
}

// mayChangeRegistrations reports whether the registrations sme is routed
// against may differ before and after its commit was applied: the source
// marked the commit (changesRegistrations), or sme is a SmCreated or
// SmUpdated whose document, or prior document (PriorSubmodel), declares an
// active BasicEventElement, whatever it observes. The markers do not cover
// whole-submodel events: MongoDB marks only a diff's element events, not an
// insert or an update without a pre-image, and PostgreSQL marks only element
// derivations. A BasicEventElement in X that observes Z must be in the index
// before Z's next change is routed, and that change may not be held at all.
// The rule errs on the side of stopping: an update of a submodel that keeps
// its BasicEventElements unchanged also counts.
//
// A whole-submodel create or update that is not the last item of its commit
// (moreInCommit) counts too: a later item of the same commit may add a
// registration that observes this submodel (PostgreSQL writes one item per
// submodel and marks none of them), and routing this item past a timeout
// would store a checkpoint inside the commit, so the replay after the stop
// would resume behind it. Element events of an unmarked multi-item commit
// still proceed: the observable perspective holds every element event, and
// a slow commit must not restart the bridge each time.
func mayChangeRegistrations(sme *event.SubmodelEvent, changesRegistrations, moreInCommit bool) bool {
	if changesRegistrations {
		return true
	}
	if sme.Type != event.SmCreated && sme.Type != event.SmUpdated {
		return false
	}
	return moreInCommit || declaresActiveBEE(sme.Submodel) || declaresActiveBEE(sme.PriorSubmodel)
}

// declaresActiveBEE reports whether sm declares an active BasicEventElement.
func declaresActiveBEE(sm aastypes.ISubmodel) bool {
	return sm != nil && slices.ContainsFunc(DiscoverFromSubmodel(sm), scanner.DiscoveredEventElement.Active)
}

// await blocks until it is safe to route ev of commitID. Only submodel events
// can be held, see gates; changesRegistrations is the commit's source
// marker, and moreInCommit tells that a later item of the same commit
// follows. Without an applied watermark it never blocks.
//
// On timeout, an event whose commit may change registrations
// (mayChangeRegistrations) fails with ErrBarrierTimeout: routing it against
// an index without that commit could miss a registration, drop the event and
// store the checkpoint past it, and later events would be routed against the
// same stale index. mirror.Run stops before Route, the restart rescans, and
// the replay routes the event against the fresh index. Every other held
// event proceeds: the index gains registrations only through commits this
// rule covers, the pipeline routes in order, and each earlier such commit was
// applied or stopped the pipeline. A commit that only removes or deactivates
// a registration without being marked (a MongoDB update without pre-image,
// for example) may still proceed; the stale registration then over-delivers
// until the Maintainer applies it, it does not drop an event. That timeout is counted, logged and recorded for the
// next consumeTimedOut. Cancellation of ctx is returned so mirror.Run shuts
// down.
func (g *commitGate) await(ctx context.Context, ev event.Event, commitID string, changesRegistrations, moreInCommit bool) error {
	if g.applied == nil {
		return nil
	}
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil || !g.gates(sme, changesRegistrations) {
		return nil
	}
	timeout := g.timeout
	if timeout <= 0 {
		timeout = defaultBarrierTimeout
	}
	err := g.applied.Await(ctx, commitID, timeout)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrWatermarkTimeout) {
		atomic.AddInt64(&g.timeouts, 1)
		if mayChangeRegistrations(sme, changesRegistrations, moreInCommit) {
			return fmt.Errorf("%w: commit %s, submodel %s, after %v; a restart routes it against a fresh scan, raise ROUTE_INDEX_BARRIER_TIMEOUT if this repeats",
				ErrBarrierTimeout, commitID, submodelIDOf(sme), timeout)
		}
		g.timedOut.Store(true)
		log := g.log
		if log == nil {
			log = slog.Default()
		}
		log.WarnContext(ctx, "route: barrier wait timed out, proceeding without confirmed registrations",
			"submodel_id", submodelIDOf(sme), "commit_id", commitID, "reason", "barrier_timeout")
		return nil
	}
	return err
}

// consumeTimedOut reports whether the preceding await timed out and resets
// the record, so it never leaks into a later, unrelated Route.
func (g *commitGate) consumeTimedOut() bool { return g.timedOut.Swap(false) }

// confirmRouted advances the routed watermark to commitID. Without one it is
// a no-op.
func (g *commitGate) confirmRouted(commitID string) {
	if g.routed != nil {
		g.routed.Advance(commitID)
	}
}

// timeoutCount is the number of await calls that gave up waiting.
func (g *commitGate) timeoutCount() int64 { return atomic.LoadInt64(&g.timeouts) }
