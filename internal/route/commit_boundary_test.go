package route

import (
	"context"
	"errors"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// These tests pin the commit-boundary contract between the route index
// Maintainer and the submodel Pipeline (#241). One database commit can yield
// several stream items sharing a CommitID. Both cross-stream signals -- the
// Maintainer's Applied watermark and the Pipeline's ConfirmRouted -- must mean
// "the whole commit is done", so they fire only on the item with
// MoreInCommit false. Each test runs a real Maintainer and a real mirror.Run
// on one shared Index and forces the unlucky interleaving with the test-fed
// sources.

// raceTimeout bounds every barrier in these tests. It is long enough that a
// test which passes never relies on a timeout firing; each test also asserts
// the timeout counters stay at zero.
const raceTimeout = 5 * time.Second

// window is how long a test lets the other side run before it checks that a
// barrier held. A broken barrier lets the other side act well within it.
const window = 150 * time.Millisecond

const commitC = "200"

func commitEvent(typ event.SubmodelEventType, sm aastypes.ISubmodel) *event.SubmodelEvent {
	return &event.SubmodelEvent{Type: typ, Submodel: sm}
}

func item(ev event.Event, cp string, more bool) mirror.StreamItem {
	return mirror.StreamItem{Event: ev, Checkpoint: mirror.Checkpoint(cp), CommitID: commitC, MoreInCommit: more}
}

// bridgeHarness is one shared Index with a Maintainer and a Pipeline router
// wired the way cmd/bridge wires them: Applied gates the Pipeline's routing,
// Routed gates the Maintainer's registration removal.
type bridgeHarness struct {
	index    *Index
	m        *Maintainer
	router   *BasicEventElementRouter
	maintSrc *fakeSource
	pipeSrc  *fakeSource
	pub      *recordingPublisher
	pipeSt   *memStore
	maintErr <-chan error
	runErr   chan error
}

func newBridgeHarness(t *testing.T, ctx context.Context, elems ...scanner.DiscoveredEventElement) *bridgeHarness {
	t.Helper()
	index := NewIndex()
	applied := NewWatermark(numericCompare)
	routed := NewWatermark(numericCompare)
	h := &bridgeHarness{
		index:    index,
		maintSrc: newFakeSource(),
		pipeSrc:  newFakeSource(),
		pub:      &recordingPublisher{},
		pipeSt:   &memStore{},
		runErr:   make(chan error, 1),
		router: &BasicEventElementRouter{
			Index: index, Barrier: applied, BarrierTimeout: raceTimeout, Routed: routed,
		},
	}
	m, err := NewMaintainer(MaintainerConfig{
		Scanner:              &fakeScanner{token: []byte("scan-token"), elems: elems, seedCommitID: "100"},
		Source:               h.maintSrc,
		Store:                &memStore{},
		Index:                index,
		Applied:              applied,
		PipelineRouted:       routed,
		DeleteBarrierTimeout: raceTimeout,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	h.m = m
	h.maintErr = runMaintainer(ctx, m)
	awaitReady(t, m, h.maintErr)
	go func() { h.runErr <- mirror.Run(ctx, h.pipeSrc, h.router, h.pub, h.pipeSt, nil) }()
	return h
}

// finish closes the Pipeline's source, waits for mirror.Run to drain and
// checks that no barrier on either side had to time out.
func (h *bridgeHarness) finish(t *testing.T) {
	t.Helper()
	close(h.pipeSrc.items)
	select {
	case err := <-h.runErr:
		if !errors.Is(err, mirror.ErrSourceTerminated) {
			t.Fatalf("mirror.Run = %v, want ErrSourceTerminated", err)
		}
	case <-time.After(raceTimeout):
		t.Fatal("mirror.Run did not return")
	}
	if got := h.router.BarrierTimeoutCount(); got != 0 {
		t.Errorf("router BarrierTimeoutCount = %d, want 0", got)
	}
	if got := h.m.DeleteBarrierTimeoutCount(); got != 0 {
		t.Errorf("maintainer DeleteBarrierTimeoutCount = %d, want 0", got)
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.After(raceTimeout)
	for !cond() {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting until %s", what)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// Create direction: commit C creates submodels A and B. The Maintainer has
// applied only A. Before the fix, Applied already stood at C, the Pipeline
// routed B against an Index without B's registration, and B was dropped.
func TestCommitBoundary_CreateWaitsForWholeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newBridgeHarness(t, ctx)

	a := commitEvent(event.SmCreated, submodelWithBEE("urn:sm:A", "Prop_A", "tA"))
	b := commitEvent(event.SmCreated, submodelWithBEE("urn:sm:B", "Prop_B", "tB"))
	h.pipeSrc.items <- item(a, "p-1", true)
	h.pipeSrc.items <- item(b, "p-2", false)

	h.maintSrc.items <- item(a, "m-1", true)
	waitUntil(t, "the Maintainer applied A", func() bool { return len(h.index.Lookup("urn:sm:A", "Prop_A")) == 1 })
	time.Sleep(window)
	if got := h.pub.count(); got != 0 {
		t.Fatalf("published %d before the Maintainer finished commit C, want 0", got)
	}

	h.maintSrc.items <- item(b, "m-2", false)
	h.finish(t)
	if got := h.pub.count(); got != 2 {
		t.Errorf("published %d, want 2 (A and B)", got)
	}
	if got := h.router.DroppedAfterBarrierCount(); got != 0 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 0", got)
	}
}

// Create direction, cross-submodel: the BEE that observes Y lives in X, and
// one commit updates Y and creates X. The event on Y must see X's
// registration, which a (commit, submodel) key would not guarantee.
func TestCommitBoundary_CrossSubmodelCreateWaitsForWholeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newBridgeHarness(t, ctx)

	y := commitEvent(event.SmUpdated, aastypes.NewSubmodel("urn:sm:Y"))
	x := commitEvent(event.SmCreated, submodelWithCrossBEE("urn:sm:X", "urn:sm:Y", "", "tY"))
	h.pipeSrc.items <- item(y, "p-1", true)
	h.pipeSrc.items <- item(x, "p-2", false)

	h.maintSrc.items <- item(y, "m-1", true)
	time.Sleep(window)
	if got := h.pipeSt.storedLen(); got != 0 {
		t.Fatalf("Pipeline processed %d items before the Maintainer finished commit C, want 0", got)
	}

	h.maintSrc.items <- item(x, "m-2", false)
	h.finish(t)
	if got := h.pub.count(); got != 1 {
		t.Errorf("published %d, want 1 (the update of Y, matched by X's BEE)", got)
	}
}

// Delete direction: commit C updates A and deletes B. The Pipeline has routed
// only A. Before the fix, ConfirmRouted(C) after A released the Maintainer,
// which removed B's registration before the Pipeline routed the delete of B.
func TestCommitBoundary_DeleteBehindAnotherItemKeepsRegistrations(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newBridgeHarness(t, ctx, mkElem("urn:sm:A", "Prop_A", "tA"), mkElem("urn:sm:B", "Prop_B", "tB"))

	a := commitEvent(event.SmUpdated, submodelWithBEE("urn:sm:A", "Prop_A", "tA"))
	b := commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:B"))
	h.maintSrc.items <- item(a, "m-1", true)
	h.maintSrc.items <- item(b, "m-2", false)

	h.pipeSrc.items <- item(a, "p-1", true)
	waitUntil(t, "the Pipeline published A", func() bool { return h.pub.count() == 1 })
	time.Sleep(window)
	assertTopics(t, h.index.Lookup("urn:sm:B", "Prop_B"), "tB")

	h.pipeSrc.items <- item(b, "p-2", false)
	h.finish(t)
	if got := h.pub.count(); got != 2 {
		t.Errorf("published %d, want 2 (A and the delete of B)", got)
	}
	waitUntil(t, "the Maintainer removed B after the commit was routed", func() bool {
		return len(h.index.Lookup("urn:sm:B", "Prop_B")) == 0
	})
}

// Delete direction, cross-submodel: commit C deletes X, whose BEE observes Y,
// and updates Y. Within one commit a delete sees the registrations before the
// commit, so the update of Y is still routed through X's BEE.
func TestCommitBoundary_CrossSubmodelDeleteKeepsRegistrationsForTheCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newBridgeHarness(t, ctx, crossElem("urn:sm:X", "urn:sm:Y", "", "tY"))

	x := commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:X"))
	y := commitEvent(event.SmUpdated, aastypes.NewSubmodel("urn:sm:Y"))
	h.maintSrc.items <- item(x, "m-1", true)
	h.maintSrc.items <- item(y, "m-2", false)

	h.pipeSrc.items <- item(x, "p-1", true)
	waitUntil(t, "the Pipeline processed the delete of X", func() bool { return h.pipeSt.storedLen() == 1 })
	time.Sleep(window)
	assertTopics(t, h.index.LookupSubmodel("urn:sm:Y"), "tY")

	h.pipeSrc.items <- item(y, "p-2", false)
	h.finish(t)
	if got := h.pub.count(); got != 1 {
		t.Errorf("published %d, want 1 (the update of Y, matched by X's BEE)", got)
	}
	waitUntil(t, "the Maintainer removed X's registration", func() bool {
		return len(h.index.LookupSubmodel("urn:sm:Y")) == 0
	})
}

// A commit that creates A and deletes X must not deadlock: the Maintainer has
// to release Applied for the commit before it waits for Routed, or each side
// waits for the other until both time out.
func TestCommitBoundary_MixedCreateAndDeleteDoesNotDeadlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newBridgeHarness(t, ctx, mkElem("urn:sm:X", "Prop_X", "tX"))

	a := commitEvent(event.SmCreated, submodelWithBEE("urn:sm:A", "Prop_A", "tA"))
	x := commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:X"))
	h.maintSrc.items <- item(a, "m-1", true)
	h.maintSrc.items <- item(x, "m-2", false)
	h.pipeSrc.items <- item(a, "p-1", true)
	h.pipeSrc.items <- item(x, "p-2", false)

	h.finish(t)
	if got := h.pub.count(); got != 2 {
		t.Errorf("published %d, want 2 (the create of A and the delete of X)", got)
	}
	waitUntil(t, "X removed and A registered", func() bool {
		return len(h.index.Lookup("urn:sm:X", "Prop_X")) == 0 && len(h.index.Lookup("urn:sm:A", "Prop_A")) == 1
	})
}

// commitMaintainerHarness runs a Maintainer alone, with Applied and PipelineRouted
// owned by the test.
type commitMaintainerHarness struct {
	m       *Maintainer
	src     *fakeSource
	st      *memStore
	applied *Watermark
	routed  *Watermark
	cache   *ObservedCache
	errCh   <-chan error
}

func newCommitMaintainerHarness(t *testing.T, ctx context.Context, elems ...scanner.DiscoveredEventElement) *commitMaintainerHarness {
	t.Helper()
	h := &commitMaintainerHarness{
		src:     newFakeSource(),
		st:      &memStore{},
		applied: NewWatermark(numericCompare),
		routed:  NewWatermark(numericCompare),
		cache:   NewObservedCache(),
	}
	m, err := NewMaintainer(MaintainerConfig{
		Scanner:              &fakeScanner{token: []byte("scan-token"), elems: elems, seedCommitID: "100"},
		Source:               h.src,
		Store:                h.st,
		Index:                NewIndex(),
		Cache:                h.cache,
		Applied:              h.applied,
		PipelineRouted:       h.routed,
		DeleteBarrierTimeout: raceTimeout,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	h.m = m
	h.errCh = runMaintainer(ctx, m)
	awaitReady(t, m, h.errCh)
	return h
}

func (h *commitMaintainerHarness) index() *Index { return h.m.cfg.Index }

func (h *commitMaintainerHarness) waitStored(t *testing.T, n int) {
	t.Helper()
	waitUntil(t, "the Maintainer stored its checkpoints", func() bool { return h.st.storedLen() >= n })
}

// Applied moves once per commit, on its last item, and that item alone is
// enough: no later commit has to arrive to release a waiter.
func TestMaintainer_AdvancesAppliedPerCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx)

	h.src.items <- item(commitEvent(event.SmCreated, submodelWithBEE("urn:sm:A", "Prop_A", "tA")), "m-1", true)
	h.waitStored(t, 1)
	if err := h.applied.Await(context.Background(), commitC, window); !errors.Is(err, ErrWatermarkTimeout) {
		t.Fatalf("Await(C) after the first of two items = %v, want ErrWatermarkTimeout", err)
	}

	h.src.items <- item(commitEvent(event.SmCreated, submodelWithBEE("urn:sm:B", "Prop_B", "tB")), "m-2", false)
	if err := h.applied.Await(context.Background(), commitC, raceTimeout); err != nil {
		t.Fatalf("Await(C) after the commit's last item = %v, want nil", err)
	}
	assertTopics(t, h.index().Lookup("urn:sm:B", "Prop_B"), "tB")
}

// A delete followed by a re-create of the same submodel in one commit leaves
// the re-created registrations, and no wait for the Pipeline is needed
// because nothing is removed.
func TestMaintainer_DeleteThenRecreateInOneCommitKeepsRegistration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "old"))

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.src.items <- item(commitEvent(event.SmCreated, submodelWithBEE("urn:sm:S", "Prop_A", "new")), "m-2", false)

	// PipelineRouted is never advanced: a pending removal would hold the
	// second checkpoint for the whole DeleteBarrierTimeout.
	start := time.Now()
	h.waitStored(t, 2)
	if waited := time.Since(start); waited > raceTimeout/2 {
		t.Errorf("commit took %v, want no wait on PipelineRouted", waited)
	}
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"), "new")
	if got := h.m.DeleteBarrierTimeoutCount(); got != 0 {
		t.Errorf("DeleteBarrierTimeoutCount = %d, want 0", got)
	}
}

// A create followed by a delete of the same submodel in one commit removes
// the registrations, at the commit's end and after the Pipeline routed it.
func TestMaintainer_CreateThenDeleteInOneCommitRemovesAfterRouted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx)

	h.src.items <- item(commitEvent(event.SmCreated, submodelWithBEE("urn:sm:S", "Prop_A", "tA")), "m-1", true)
	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-2", false)
	if err := h.applied.Await(context.Background(), commitC, raceTimeout); err != nil {
		t.Fatalf("Await(C) = %v, want Applied released before the removal waits", err)
	}
	time.Sleep(window)
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"), "tA")
	if got := h.st.storedLen(); got != 1 {
		t.Fatalf("stored %d checkpoints, want 1: the commit's last item waits for PipelineRouted", got)
	}

	h.routed.Advance(commitC)
	h.waitStored(t, 2)
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"))
}

// The observed-subtree cache follows the same rule as the Index: a deleted
// submodel's entry stays until the commit's end, because the Pipeline may
// still translate a later item of that commit through it.
func TestMaintainer_DeleteClearsCacheAtCommitEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx)

	h.src.items <- mirror.StreamItem{
		Event:      commitEvent(event.SmCreated, submodelWithBEE("urn:sm:S", "", "t1")),
		Checkpoint: mirror.Checkpoint("m-0"),
		CommitID:   "150",
	}
	h.waitStored(t, 1)
	if _, ok := h.cache.Get("Submodel", "urn:sm:S", ""); !ok {
		t.Fatal("expected a cache entry before the delete")
	}

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.waitStored(t, 2)
	if _, ok := h.cache.Get("Submodel", "urn:sm:S", ""); !ok {
		t.Fatal("cache entry cleared before the commit ended")
	}

	h.src.items <- item(commitEvent(event.SmUpdated, aastypes.NewSubmodel("urn:sm:Other")), "m-2", false)
	h.routed.Advance(commitC)
	h.waitStored(t, 3)
	if _, ok := h.cache.Get("Submodel", "urn:sm:S", ""); ok {
		t.Error("cache entry still present after the commit ended")
	}
}

// A source that starts the next commit without marking the end of the
// previous one must not strand that commit's deletes: they are flushed when
// the CommitID changes.
func TestMaintainer_FlushesDeletesWhenCommitChangesWithoutEndMarker(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "tA"))
	h.routed.Advance(commitC)

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.src.items <- mirror.StreamItem{
		Event:      commitEvent(event.SmCreated, submodelWithBEE("urn:sm:T", "Prop_B", "tB")),
		Checkpoint: mirror.Checkpoint("m-2"),
		CommitID:   "300",
	}
	h.waitStored(t, 2)
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"))
	if err := h.applied.Await(context.Background(), "300", raceTimeout); err != nil {
		t.Fatalf("Await(300) = %v, want nil", err)
	}
}

// Shutdown while a commit's deletes wait for the Pipeline: Run exits with the
// context error, the registrations are not removed without the Pipeline's
// confirmation, and the commit's last checkpoint is not stored. (A restart
// rebuilds the Index from a scan in any case.)
func TestMaintainer_CancelWhileDeleteWaitsKeepsRegistrationsAndCheckpoint(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "tA"))

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", false)
	if err := h.applied.Await(context.Background(), commitC, raceTimeout); err != nil {
		t.Fatalf("Await(C) = %v, want Applied released before the removal waits", err)
	}
	cancel()
	select {
	case err := <-h.errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(raceTimeout):
		t.Fatal("Run did not return after cancel")
	}
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"), "tA")
	if got := h.st.storedLen(); got != 0 {
		t.Errorf("stored %d checkpoints, want 0: the interrupted commit must be replayed", got)
	}
	if got := h.m.DeleteBarrierTimeoutCount(); got != 0 {
		t.Errorf("DeleteBarrierTimeoutCount = %d, want 0", got)
	}
}

// Only a submodel-level create or update supersedes a pending delete. An
// element event of the deleted submodel in the same commit does not bring it
// back, so its registrations are still removed at the commit's end.
func TestMaintainer_ElementEventDoesNotSupersedePendingDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "tA"))
	h.routed.Advance(commitC)

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.src.items <- item(&event.SubmodelEvent{
		Type: event.SmeUpdated, SubmodelID: "urn:sm:S", ElementIDShortPath: "Prop_A",
		Submodel: aastypes.NewSubmodel("urn:sm:S"),
	}, "m-2", false)
	h.waitStored(t, 2)
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"))
}

// An update (not only a create) of a deleted submodel later in the same
// commit supersedes the delete.
func TestMaintainer_UpdateSupersedesPendingDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "old"))

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.src.items <- item(commitEvent(event.SmUpdated, submodelWithBEE("urn:sm:S", "Prop_A", "new")), "m-2", false)
	h.waitStored(t, 2)
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"), "new")
	if got := h.m.DeleteBarrierTimeoutCount(); got != 0 {
		t.Errorf("DeleteBarrierTimeoutCount = %d, want 0 (nothing left to remove)", got)
	}
}

// Several deletes in one commit wait together for the Pipeline and are all
// removed at the commit's end. A delete of one submodel is not superseded by
// a create of another.
func TestMaintainer_SeveralDeletesInOneCommitRemovedTogether(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx,
		mkElem("urn:sm:A", "Prop_A", "tA"), mkElem("urn:sm:B", "Prop_B", "tB"))

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:A")), "m-1", true)
	h.src.items <- item(commitEvent(event.SmCreated, submodelWithBEE("urn:sm:C", "Prop_C", "tC")), "m-2", true)
	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:B")), "m-3", false)
	h.waitStored(t, 2)
	time.Sleep(window)
	assertTopics(t, h.index().Lookup("urn:sm:A", "Prop_A"), "tA")
	assertTopics(t, h.index().Lookup("urn:sm:B", "Prop_B"), "tB")

	h.routed.Advance(commitC)
	h.waitStored(t, 3)
	assertTopics(t, h.index().Lookup("urn:sm:A", "Prop_A"))
	assertTopics(t, h.index().Lookup("urn:sm:B", "Prop_B"))
	assertTopics(t, h.index().Lookup("urn:sm:C", "Prop_C"), "tC")
}

// Shutdown while the deletes of a commit without end marker wait for the
// Pipeline, flushed because the next commit's item arrived: Run exits with
// the context error, the registrations stay, and the next commit's item is
// neither applied nor stored.
func TestMaintainer_CancelWhileFlushOnCommitChangeWaits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newCommitMaintainerHarness(t, ctx, mkElem("urn:sm:S", "Prop_A", "tA"))

	h.src.items <- item(commitEvent(event.SmDeleted, aastypes.NewSubmodel("urn:sm:S")), "m-1", true)
	h.src.items <- mirror.StreamItem{
		Event:      commitEvent(event.SmCreated, submodelWithBEE("urn:sm:T", "Prop_B", "tB")),
		Checkpoint: mirror.Checkpoint("m-2"),
		CommitID:   "300",
	}
	if err := h.applied.Await(context.Background(), commitC, raceTimeout); err != nil {
		t.Fatalf("Await(C) = %v, want Applied released before the removal waits", err)
	}
	time.Sleep(window)
	cancel()
	select {
	case err := <-h.errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(raceTimeout):
		t.Fatal("Run did not return after cancel")
	}
	assertTopics(t, h.index().Lookup("urn:sm:S", "Prop_A"), "tA")
	assertTopics(t, h.index().Lookup("urn:sm:T", "Prop_B"))
	if got := h.st.storedLen(); got > 1 {
		t.Errorf("stored %d checkpoints, want at most 1: the next commit's item was not processed", got)
	}
	if err := h.applied.Await(context.Background(), "300", window); !errors.Is(err, ErrWatermarkTimeout) {
		t.Errorf("Await(300) = %v, want ErrWatermarkTimeout: commit 300 was never applied", err)
	}
}
