package route

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrWatermarkTimeout is returned by Watermark.Await when timeout elapses
// before the watermark passes the requested commit. It is not fatal: callers
// may choose to proceed anyway (see BasicEventElementRouter.Await).
var ErrWatermarkTimeout = errors.New("route: watermark wait timed out")

// Watermark tracks the most recently applied commit position on one source's
// change stream and lets callers block until a given commit has been
// applied. It is the happens-before signal the Maintainer/Pipeline race
// needs: it lets one side wait for proof that the other has finished with a
// given commit, instead of racing an unsynchronized index lookup against it —
// used in both directions of that race (the Pipeline waiting on the
// Maintainer's applied commits, and the Maintainer waiting on the Pipeline's
// routed commits before removing a deleted submodel's registrations).
//
// compare imposes the total order over the commit IDs produced by one
// source (see mongo/cdc.CompareCommitID, postgres/cdc.CompareCommitID) — the
// same source's comparator the commit IDs passed to Advance and Await must
// originate from. All methods are safe for concurrent use.
//
// Zero value is not usable; construct with NewWatermark.
type Watermark struct {
	compare func(a, b string) int

	mu      sync.Mutex
	current string
	notify  chan struct{}
}

// NewWatermark returns a Watermark ordered by compare.
func NewWatermark(compare func(a, b string) int) *Watermark {
	return &Watermark{
		compare: compare,
		notify:  make(chan struct{}),
	}
}

// Advance records commitID as applied if it is newer than the current
// watermark (or none has been recorded yet), and wakes every Await call
// blocked on a commit it now satisfies. An empty commitID, or one that is
// not strictly newer than the current watermark, is a no-op — callers may
// advance with every consumed stream item's CommitID unconditionally,
// including empty ones from checkpoint-only items.
func (w *Watermark) Advance(commitID string) {
	if commitID == "" {
		return
	}
	w.mu.Lock()
	if w.current != "" && w.compare(commitID, w.current) <= 0 {
		w.mu.Unlock()
		return
	}
	w.current = commitID
	ch := w.notify
	w.notify = make(chan struct{})
	w.mu.Unlock()
	close(ch)
}

// Await blocks until the watermark has passed commitID, ctx is cancelled, or
// timeout elapses. Returns nil if already satisfied (checked before any wait
// channel is allocated) or satisfied before the deadline, ctx.Err() on
// cancellation, ErrWatermarkTimeout on expiry. An empty commitID is always
// already satisfied.
func (w *Watermark) Await(ctx context.Context, commitID string, timeout time.Duration) error {
	if commitID == "" {
		return nil
	}
	w.mu.Lock()
	if w.current != "" && w.compare(w.current, commitID) >= 0 {
		w.mu.Unlock()
		return nil
	}
	ch := w.notify
	w.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-ch:
			w.mu.Lock()
			satisfied := w.current != "" && w.compare(w.current, commitID) >= 0
			next := w.notify
			w.mu.Unlock()
			if satisfied {
				return nil
			}
			ch = next
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return ErrWatermarkTimeout
		}
	}
}
