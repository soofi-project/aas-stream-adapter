package route

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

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
	// gateElementEvents also holds element-level events (SmeCreated,
	// SmeUpdated, SmeDeleted). Set when the observable perspective reads the
	// Maintainer-fed ObservedCache, which must be as fresh as the commit.
	gateElementEvents bool
	log               *slog.Logger

	timedOut atomic.Bool
	timeouts int64
}

// gates reports whether await holds sme until the applied watermark passed
// its commit.
func (g *commitGate) gates(sme *event.SubmodelEvent) bool {
	switch sme.Type {
	case event.SmCreated, event.SmUpdated:
		return true
	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		return g.gateElementEvents
	}
	return false
}

// await blocks until it is safe to route ev of commitID. Only submodel events
// can be held, see gates. Without an applied watermark it never blocks. A
// timeout is not an error: the wait is counted, logged and recorded for the
// next consumeTimedOut, and routing proceeds. Cancellation of ctx is returned
// so mirror.Run shuts down.
func (g *commitGate) await(ctx context.Context, ev event.Event, commitID string) error {
	if g.applied == nil {
		return nil
	}
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil || !g.gates(sme) {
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
		g.timedOut.Store(true)
		log := g.log
		if log == nil {
			log = slog.Default()
		}
		log.WarnContext(ctx, "route: barrier wait timed out, proceeding without confirmed registrations/cache freshness",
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
