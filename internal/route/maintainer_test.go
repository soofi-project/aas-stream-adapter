package route

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// fakeScanner returns canned scan results. It also implements
// scanner.CommitIDCapturer via seedCommitID, so tests can exercise
// Maintainer.Run's watermark-seeding path — see plainScanner for the
// control case of a scanner that does NOT implement it.
type fakeScanner struct {
	elems        []scanner.DiscoveredEventElement
	token        scanner.ResumeToken
	err          error
	seedCommitID string
}

func (f *fakeScanner) Scan(context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	return f.elems, f.token, f.err
}

// LastScanCommitID implements scanner.CommitIDCapturer.
func (f *fakeScanner) LastScanCommitID() string { return f.seedCommitID }

var _ scanner.CommitIDCapturer = (*fakeScanner)(nil)

// plainScanner is a scanner.BasicEventElementScanner that deliberately does
// NOT implement scanner.CommitIDCapturer, to pin Maintainer.Run's silent
// fallback (no watermark seed) when the type assertion in Run fails.
type plainScanner struct {
	token scanner.ResumeToken
}

func (f *plainScanner) Scan(context.Context) ([]scanner.DiscoveredEventElement, scanner.ResumeToken, error) {
	return nil, f.token, nil
}

// fakeSource records the checkpoints Start is called with and serves items
// from a test-fed channel. failFirst makes the first Start call fail, to
// exercise the persisted-token fallback.
type fakeSource struct {
	items      chan mirror.StreamItem
	starts     []mirror.Checkpoint
	failFirst  error
	onStart    func()
	startCalls int

	confirmMu sync.Mutex
	confirmed []string
}

// ConfirmCheckpoint makes fakeSource a mirror.CheckpointConfirmer: the
// maintainer is a second driver of the same adapters mirror.Run drives, and a
// source that gates state on checkpoint durability has to hear it from both.
func (f *fakeSource) ConfirmCheckpoint(cp mirror.Checkpoint) {
	f.confirmMu.Lock()
	defer f.confirmMu.Unlock()
	f.confirmed = append(f.confirmed, string(cp))
}

func (f *fakeSource) confirmedCheckpoints() []string {
	f.confirmMu.Lock()
	defer f.confirmMu.Unlock()
	return append([]string(nil), f.confirmed...)
}

var _ mirror.CheckpointConfirmer = (*fakeSource)(nil)

func newFakeSource() *fakeSource {
	return &fakeSource{items: make(chan mirror.StreamItem, 16)}
}

func (f *fakeSource) Name() string { return "fake-source" }

func (f *fakeSource) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	f.startCalls++
	f.starts = append(f.starts, from)
	if f.failFirst != nil && f.startCalls == 1 {
		return nil, f.failFirst
	}
	if f.onStart != nil {
		f.onStart()
	}
	out := make(chan mirror.StreamItem)
	go func() {
		defer close(out)
		for {
			select {
			case item, ok := <-f.items:
				if !ok {
					return
				}
				select {
				case out <- item:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// memStore is an in-memory mirror.CheckpointStore recording every Store call.
type memStore struct {
	mu       sync.Mutex
	cp       mirror.Checkpoint
	stored   []mirror.Checkpoint
	storeErr error
}

func (m *memStore) Load(context.Context) (mirror.Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cp, nil
}

func (m *memStore) Store(_ context.Context, cp mirror.Checkpoint) error {
	if m.storeErr != nil {
		return m.storeErr
	}
	m.mu.Lock()
	m.stored = append(m.stored, cp)
	m.cp = cp
	m.mu.Unlock()
	return nil
}

func (m *memStore) storedLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.stored)
}

func (m *memStore) storedAt(i int) mirror.Checkpoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stored[i]
}

func (m *memStore) Close() error { return nil }

// newTestMaintainer wires a Maintainer from the given fakes with defaults for
// the rest.
func newTestMaintainer(t *testing.T, sc scanner.BasicEventElementScanner, src mirror.SourceAdapter, st mirror.CheckpointStore) (*Maintainer, *Index) {
	t.Helper()
	ix := NewIndex()
	m, err := NewMaintainer(MaintainerConfig{Scanner: sc, Source: src, Store: st, Index: ix})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	return m, ix
}

// runMaintainer starts m.Run in a goroutine and returns its error channel.
func runMaintainer(ctx context.Context, m *Maintainer) <-chan error {
	errCh := make(chan error, 1)
	go func() { errCh <- m.Run(ctx) }()
	return errCh
}

func awaitReady(t *testing.T, m *Maintainer, errCh <-chan error) {
	t.Helper()
	select {
	case <-m.Ready():
	case err := <-errCh:
		t.Fatalf("Run returned before Ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Ready")
	}
}

func awaitErr(t *testing.T, errCh <-chan error) error {
	t.Helper()
	select {
	case err := <-errCh:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Run to return")
		return nil
	}
}

func TestNewMaintainer_ValidatesDeps(t *testing.T) {
	sc := &fakeScanner{}
	src := newFakeSource()
	st := &memStore{}
	ix := NewIndex()

	cases := []struct {
		name string
		cfg  MaintainerConfig
	}{
		{"nil scanner", MaintainerConfig{Source: src, Store: st, Index: ix}},
		{"nil source", MaintainerConfig{Scanner: sc, Store: st, Index: ix}},
		{"nil store", MaintainerConfig{Scanner: sc, Source: src, Index: ix}},
		{"nil index", MaintainerConfig{Scanner: sc, Source: src, Store: st}},
	}
	for _, tc := range cases {
		if _, err := NewMaintainer(tc.cfg); err == nil {
			t.Errorf("NewMaintainer(%s) succeeded, want error", tc.name)
		}
	}

	if _, err := NewMaintainer(MaintainerConfig{Scanner: sc, Source: src, Store: st, Index: ix}); err != nil {
		t.Errorf("NewMaintainer with full config: %v", err)
	}
}

func TestRun_BuildsIndexBeforeReady(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{
		elems: []scanner.DiscoveredEventElement{mkElem("urn:sm:1", "Prop_A", "t1")},
		token: []byte("scan-token"),
	}
	src := newFakeSource()
	m, ix := newTestMaintainer(t, sc, src, &memStore{})

	// The scan result must be in the index by the time the stream is opened.
	sizeAtStart := -1
	src.onStart = func() { sizeAtStart = ix.Size() }

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	if sizeAtStart != 1 {
		t.Errorf("index size at Start = %d, want 1 (scan applied before stream open)", sizeAtStart)
	}
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"), "t1")

	cancel()
	if err := awaitErr(t, errCh); !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled", err)
	}
}

func TestRun_UsesPersistedCheckpoint(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{cp: mirror.Checkpoint("persisted-token")}
	m, _ := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	if len(src.starts) != 1 || string(src.starts[0]) != "persisted-token" {
		t.Errorf("Start called with %q, want [persisted-token]", src.starts)
	}
	cancel()
	awaitErr(t, errCh)
}

func TestRun_FallsBackToScanToken_WhenStoreEmpty(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	m, _ := newTestMaintainer(t, sc, src, &memStore{})

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	if len(src.starts) != 1 || string(src.starts[0]) != "scan-token" {
		t.Errorf("Start called with %q, want [scan-token]", src.starts)
	}
	cancel()
	awaitErr(t, errCh)
}

func TestRun_FallsBackToScanToken_WhenPersistedRejected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	src.failFirst = errors.New("resume token no longer in the oplog")
	st := &memStore{cp: mirror.Checkpoint("stale-token")}
	m, _ := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	if len(src.starts) != 2 {
		t.Fatalf("Start called %d times, want 2 (stale token, then scan token)", len(src.starts))
	}
	if string(src.starts[0]) != "stale-token" || string(src.starts[1]) != "scan-token" {
		t.Errorf("Start calls = %q, want [stale-token scan-token]", src.starts)
	}
	cancel()
	awaitErr(t, errCh)
}

func TestRun_ScanTokenNotBytes_Errors(t *testing.T) {
	sc := &fakeScanner{token: 12345} // not a []byte
	m, _ := newTestMaintainer(t, sc, newFakeSource(), &memStore{})

	if err := m.Run(context.Background()); err == nil {
		t.Fatal("Run succeeded with a non-[]byte scan token, want error")
	}
}

func TestRun_ScanError_Propagates(t *testing.T) {
	scanErr := errors.New("scan failed")
	sc := &fakeScanner{err: scanErr}
	m, _ := newTestMaintainer(t, sc, newFakeSource(), &memStore{})

	if err := m.Run(context.Background()); !errors.Is(err, scanErr) {
		t.Fatalf("Run = %v, want wrapped %v", err, scanErr)
	}
}

func TestRun_AppliesEventsAndStoresCheckpointPerEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	m, ix := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event: &event.SubmodelEvent{
			Type:     event.SmCreated,
			Submodel: submodelWithBEE("urn:sm:9", "Prop_X", "tx"),
		},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	src.items <- mirror.StreamItem{
		Event: &event.SubmodelEvent{
			Type:     event.SmUpdated,
			Submodel: submodelWithBEE("urn:sm:9", "Prop_Y", "ty"),
		},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	// Events were applied in order: Prop_X was replaced by Prop_Y.
	assertTopics(t, ix.Lookup("urn:sm:9", "Prop_X"))
	assertTopics(t, ix.Lookup("urn:sm:9", "Prop_Y"), "ty")
	if string(st.storedAt(0)) != "cp-1" || string(st.storedAt(1)) != "cp-2" {
		t.Errorf("stored checkpoints = [%s %s], want [cp-1 cp-2]", st.storedAt(0), st.storedAt(1))
	}
	// And each one is reported back to the source. Without this the identity
	// index of a PostgreSQL source driven by the maintainer would never be
	// written and its WAL never released.
	if got := src.confirmedCheckpoints(); len(got) != 2 || got[0] != "cp-1" || got[1] != "cp-2" {
		t.Errorf("confirmed checkpoints = %v, want [cp-1 cp-2]", got)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_NilEventItem_StillStoresAndConfirmsCheckpoint proves that a stream
// item with a nil Event (a checkpoint-only tick) still advances the persisted
// checkpoint and confirms a CheckpointConfirmer-backed source, matching
// mirror.Run's behavior for its own checkpoint-only items. Without this, a
// sustained quiet period of nil-Event items would never persist a checkpoint
// or confirm the source, pinning both forever.
func TestRun_NilEventItem_StillStoresAndConfirmsCheckpoint(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	m, _ := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      nil,
		Checkpoint: mirror.Checkpoint("cp-nil-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if string(st.storedAt(0)) != "cp-nil-1" {
		t.Errorf("stored checkpoint = %s, want cp-nil-1", st.storedAt(0))
	}
	if got := src.confirmedCheckpoints(); len(got) != 1 || got[0] != "cp-nil-1" {
		t.Errorf("confirmed checkpoints = %v, want [cp-nil-1]", got)
	}

	cancel()
	awaitErr(t, errCh)
}

func TestRun_ReturnsOnStoreError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	storeErr := errors.New("disk full")
	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{storeErr: storeErr}
	m, _ := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:1", "P", "t")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	if err := awaitErr(t, errCh); !errors.Is(err, storeErr) {
		t.Fatalf("Run = %v, want wrapped %v", err, storeErr)
	}
}

func TestRun_ReturnsErrorWhenStreamEnds(t *testing.T) {
	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	m, _ := newTestMaintainer(t, sc, src, &memStore{})

	errCh := runMaintainer(context.Background(), m)
	awaitReady(t, m, errCh)

	// The source's item channel closes without ctx being cancelled — the
	// stream terminated irrecoverably. Run must surface that, not return nil.
	close(src.items)

	if err := awaitErr(t, errCh); !errors.Is(err, ErrStreamEnded) {
		t.Fatalf("Run = %v, want ErrStreamEnded", err)
	}
}

// TestRun_SeedsAppliedWatermarkFromScan pins the cold-start fix for the
// create/update direction of the Maintainer/Pipeline race: without a seed, a
// Pipeline event whose commit predates the scan would block until the
// Maintainer's own stream replays that exact commit — which never happens on
// a quiet collection, since no stream item is fed here at all. Deterministic:
// no stream item, no sleep beyond the bounded Await itself.
func TestRun_SeedsAppliedWatermarkFromScan(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token"), seedCommitID: "100"}
	src := newFakeSource()
	applied := NewWatermark(numericCompare)
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: &memStore{}, Index: NewIndex(), Applied: applied,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	awaitCtx, awaitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer awaitCancel()
	if err := applied.Await(awaitCtx, "100", 50*time.Millisecond); err != nil {
		t.Errorf("Await(100) after Ready = %v, want nil (scan seed should have advanced the watermark)", err)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_ScannerWithoutCommitIDCapturer_LeavesWatermarkUnseeded is the
// control for TestRun_SeedsAppliedWatermarkFromScan: a scanner that does not
// implement scanner.CommitIDCapturer must leave the watermark unseeded (Run
// falls back silently, exactly as it did before seeding existed), not panic
// or seed a zero value that would satisfy every Await.
func TestRun_ScannerWithoutCommitIDCapturer_LeavesWatermarkUnseeded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &plainScanner{token: []byte("scan-token")}
	src := newFakeSource()
	applied := NewWatermark(numericCompare)
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: &memStore{}, Index: NewIndex(), Applied: applied,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	if err := applied.Await(context.Background(), "100", 50*time.Millisecond); !errors.Is(err, ErrWatermarkTimeout) {
		t.Errorf("Await(100) = %v, want ErrWatermarkTimeout (no seed was applied)", err)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_AdvancesAppliedWatermarkPerStreamItem pins the steady-state half
// of the create/update watermark fix: the scan seed alone only covers commits
// at or before the scan position, so the loop must also advance the
// watermark for every consumed stream item — this is what lets the barrier
// eventually release for activity that happens AFTER the scan. The seed is
// deliberately strictly lower than the item's CommitID (100 < 200) so a
// passing Await("200") can only be explained by the loop's own Advance
// call, not by the seed alone.
func TestRun_AdvancesAppliedWatermarkPerStreamItem(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token"), seedCommitID: "100"}
	src := newFakeSource()
	st := &memStore{}
	applied := NewWatermark(numericCompare)
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Applied: applied,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	// Not yet satisfied: only the scan seed (100) has been applied.
	if err := applied.Await(context.Background(), "200", 50*time.Millisecond); !errors.Is(err, ErrWatermarkTimeout) {
		t.Fatalf("Await(200) before the item = %v, want ErrWatermarkTimeout", err)
	}

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:1", "P", "t")},
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   "200",
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if err := applied.Await(context.Background(), "200", 2*time.Second); err != nil {
		t.Errorf("Await(200) after the item = %v, want nil (the loop's Advance must have run)", err)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_NilPipelineRouted_RemovesSubmodelImmediately is the control test
// pinning the pre-fix hazard: with PipelineRouted unset, a SmDeleted item
// still removes the submodel from the Index immediately (today's behavior,
// unchanged when the field is unset).
func TestRun_NilPipelineRouted_RemovesSubmodelImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{
		token: []byte("scan-token"),
		elems: []scanner.DiscoveredEventElement{mkElem("urn:sm:del", "Prop_A", "t1")},
	}
	src := newFakeSource()
	st := &memStore{}
	m, ix := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"), "t1")

	src.items <- mirror.StreamItem{
		Event: &event.SubmodelEvent{
			Type:     event.SmDeleted,
			Submodel: submodelWithBEE("urn:sm:del", "Prop_A", "t1"),
		},
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   "10_1",
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"))
}

// TestRun_DeletesDeferRemovalUntilPipelineRoutedCatchesUp pins the
// deferred-removal fix for the delete direction of the Maintainer/Pipeline
// race: with PipelineRouted set, a SmDeleted item's registrations must stay
// in the Index until PipelineRouted proves the pipeline has finished
// routing the same commit — only then does Index.Apply (and therefore
// RemoveSubmodel) run.
func TestRun_DeletesDeferRemovalUntilPipelineRoutedCatchesUp(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{
		token: []byte("scan-token"),
		elems: []scanner.DiscoveredEventElement{mkElem("urn:sm:del", "Prop_A", "t1")},
	}
	src := newFakeSource()
	st := &memStore{}
	pipelineRouted := NewWatermark(numericCompare)
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(),
		PipelineRouted: pipelineRouted, DeleteBarrierTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	ix := m.cfg.Index

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"), "t1")

	src.items <- mirror.StreamItem{
		Event: &event.SubmodelEvent{
			Type:     event.SmDeleted,
			Submodel: submodelWithBEE("urn:sm:del", "Prop_A", "t1"),
		},
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   "200",
	}

	// The removal must not have happened yet: PipelineRouted hasn't advanced.
	time.Sleep(100 * time.Millisecond)
	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"), "t1")
	if got := st.storedLen(); got != 0 {
		t.Fatalf("stored %d checkpoints before PipelineRouted advanced, want 0 (removal must still be blocked)", got)
	}

	// Simulate the Pipeline having routed the same commit.
	pipelineRouted.Advance("200")

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints after PipelineRouted advanced, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"))

	cancel()
	awaitErr(t, errCh)
}

// TestRun_PopulatesCacheAlongsideIndexApply pins that Maintainer.applyCache
// keeps Cache current on the same SmCreated/SmUpdated events that feed
// Index.Apply -- a whole-submodel registration's entry appears with the
// event's own Submodel document.
func TestRun_PopulatesCacheAlongsideIndexApply(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	sm := submodelWithBEE("urn:sm:cache", "", "t1")
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: sm},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	state, ok := cache.Get("Submodel", "urn:sm:cache", "")
	if !ok {
		t.Fatal("expected a cache entry for the whole-submodel registration")
	}
	if state.submodel != sm {
		t.Error("cached submodel does not match the event's own document")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_CachePrunesOnUpdateWhenRegistrationRemoved pins that a second
// SmUpdated whose document no longer contains a BasicEventElement removes the
// stale cache entry, mirroring Index's own prune-on-replace behavior.
func TestRun_CachePrunesOnUpdateWhenRegistrationRemoved(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:cache", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:cache", ""); !ok {
		t.Fatal("expected a cache entry after the first SmCreated")
	}

	// Second update: an empty submodel, no BasicEventElement left.
	emptySM := aastypes.NewSubmodel("urn:sm:cache")
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmUpdated, Submodel: emptySM},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}
	deadline = time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:cache", ""); ok {
		t.Error("cache entry should have been pruned once the registration disappeared")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SmDeletedClearsCacheViaRemoveTarget pins that a SmDeleted event
// clears the target's cache entries unconditionally, via RemoveTarget.
func TestRun_SmDeletedClearsCacheViaRemoveTarget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:del2", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:del2", ""); !ok {
		t.Fatal("expected a cache entry before the delete")
	}

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmDeleted, Submodel: submodelWithBEE("urn:sm:del2", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}
	deadline = time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:del2", ""); ok {
		t.Error("cache entry should have been cleared by SmDeleted")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_NilCache_NoPanicNoBehaviorChange pins that MaintainerConfig.Cache
// left nil (today's default) does not panic and leaves Index-only behavior
// unchanged.
func TestRun_NilCache_NoPanicNoBehaviorChange(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	m, ix := newTestMaintainer(t, sc, src, st)

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:nilcache", "P", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	assertTopics(t, ix.Lookup("urn:sm:nilcache", "P"), "t1")

	cancel()
	awaitErr(t, errCh)
}

// TestRun_DeleteBarrierTimeout_ProceedsAndCounts pins the timeout escape
// hatch: if PipelineRouted never advances, the removal proceeds anyway after
// DeleteBarrierTimeout, and DeleteBarrierTimeoutCount reflects it — the
// actionable observability signal for sustained Pipeline backpressure.
// TestRun_SeedsCrossSubmodelTarget_OnNewRegistration pins the cache seed
// read: when a BasicEventElement declared in a just-changed submodel observes
// a different
// target submodel the Cache has no entry for yet, applyCache issues one
// explicit read via SeedReader and seeds the cache through the existing
// RefreshSubmodel population path -- not a second one.
func TestRun_SeedsCrossSubmodelTarget_OnNewRegistration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	targetSM := aastypes.NewSubmodel("urn:sm:target")
	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return targetSM, nil
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:target", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 1 || seedCalls[0] != "urn:sm:target" {
		t.Fatalf("seedCalls = %v, want [urn:sm:target]", seedCalls)
	}
	if _, ok := cache.Get("Submodel", "urn:sm:target", ""); !ok {
		t.Fatal("expected the cross-submodel target to be seeded into the cache")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_NotCalledForSameSubmodelObservation pins that a BEE
// observing its own containing submodel never triggers SeedReader -- that
// case is already covered by the ordinary RefreshSubmodel(submodelID, ...)
// call, and calling SeedReader for it would be redundant.
func TestRun_SeedReader_NotCalledForSameSubmodelObservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return nil, errors.New("should not be called")
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:self", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 0 {
		t.Fatalf("seedCalls = %v, want none (same-submodel observation)", seedCalls)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_NotCalledForUnroutableKind pins the highest-risk guard
// in the whole change: a BEE observing an AAS (never cache-routable, see
// unroutableObservedKind) must never trigger a seed read. Without this
// filter, a submodel containing such a registration would issue a doomed
// SeedReader call on every write to it -- exactly the per-data-change cost
// the seed read must never impose.
func TestRun_SeedReader_NotCalledForUnroutableKind(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return nil, errors.New("should not be called")
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	observed := modelRef(aastypes.NewKey(aastypes.KeyTypesAssetAdministrationShell, "urn:aas:1"))
	bee := newBEE(observed)
	bee.SetIDShort(strptr("Event_aas"))
	bee.SetMessageTopic(strptr("t-aas"))
	sm := aastypes.NewSubmodel("urn:sm:aas-observer")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: sm},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 0 {
		t.Fatalf("seedCalls = %v, want none (AAS-kind is never cache-routable)", seedCalls)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_NotRetriggeredOnUnrelatedWrite pins the "per
// registration-event cost, not per-data-change cost" requirement: once a
// cross-submodel target has been seeded, a later unrelated write to the
// containing submodel must not call SeedReader again -- Cache.Get already
// hits.
func TestRun_SeedReader_NotRetriggeredOnUnrelatedWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	targetSM := aastypes.NewSubmodel("urn:sm:target")
	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return targetSM, nil
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:target", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	// A second, unrelated update to the same containing submodel (same
	// registration re-discovered, nothing new).
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmUpdated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:target", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 1 {
		t.Fatalf("seedCalls = %v, want exactly 1 (no re-trigger on unrelated write)", seedCalls)
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_DedupsWithinOneEvent pins that two BasicEventElements in
// the same submodel observing the same cross-submodel target at different
// paths trigger exactly one SeedReader call, and that the single
// RefreshSubmodel it feeds seeds both registrations' cache keys.
func TestRun_SeedReader_DedupsWithinOneEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	targetSM := aastypes.NewSubmodel("urn:sm:target")
	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return targetSM, nil
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	beeA := newBEE(modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:target"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "PathA"),
	))
	beeA.SetIDShort(strptr("Event_a"))
	beeA.SetMessageTopic(strptr("ta"))
	beeB := newBEE(modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:target"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "PathB"),
	))
	beeB.SetIDShort(strptr("Event_b"))
	beeB.SetMessageTopic(strptr("tb"))
	sm := aastypes.NewSubmodel("urn:sm:containing")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{beeA, beeB})

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: sm},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 1 {
		t.Fatalf("seedCalls = %v, want exactly 1 (dedup within one event)", seedCalls)
	}
	if _, ok := cache.Get("SubmodelElement", "urn:sm:target", "PathA"); !ok {
		t.Error("expected PathA registration to be seeded")
	}
	if _, ok := cache.Get("SubmodelElement", "urn:sm:target", "PathB"); !ok {
		t.Error("expected PathB registration to be seeded")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_FailureDoesNotRetryOnLaterUnrelatedWrites pins the
// negative marker's purpose: after one failed seed-read attempt for a
// cross-submodel target, later unrelated writes to the containing submodel
// must not retry the read -- otherwise a permanently-dangling registration
// would reintroduce a per-write cost. The cache entry must stay a miss (not
// a hit carrying a nil document).
func TestRun_SeedReader_FailureDoesNotRetryOnLaterUnrelatedWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	seedErr := errors.New("target not found")
	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return nil, seedErr
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:dangling", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmUpdated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:dangling", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 1 {
		t.Fatalf("seedCalls = %v, want exactly 1 (no retry after a failed attempt)", seedCalls)
	}
	if _, ok := cache.Get("Submodel", "urn:sm:dangling", ""); ok {
		t.Error("cache entry must stay a miss after a failed seed read, not a hit with a nil document")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_TargetsOwnEvent_PopulatesCacheAfterPriorFailedSeed pins that
// seedAttempted only suppresses the seed-read retry -- it must not block the
// ordinary RefreshSubmodel population path once the target submodel finally
// emits its own SmCreated.
func TestRun_TargetsOwnEvent_PopulatesCacheAfterPriorFailedSeed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		return nil, errors.New("target not found")
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	// The BEE is registered before its target exists -- one failed seed
	// attempt for "urn:sm:latecomer".
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:latecomer", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:latecomer", ""); ok {
		t.Fatal("expected a miss after the failed seed attempt")
	}

	// The target finally arrives on its own.
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: aastypes.NewSubmodel("urn:sm:latecomer")},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}
	deadline = time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, ok := cache.Get("Submodel", "urn:sm:latecomer", ""); !ok {
		t.Error("expected the target's own SmCreated to populate the cache despite the prior failed seed attempt")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_NewPathOnAlreadySeededTarget_TriggersAnotherRead pins the
// subtlest correctness requirement in the design: a successful seed
// must NOT mark the target as "don't retry" -- otherwise a second BEE added
// later, observing the same already-seeded target at a *new* path, would
// never get its own cache entry seeded until the target happened to change on
// its own.
func TestRun_SeedReader_NewPathOnAlreadySeededTarget_TriggersAnotherRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	targetSM := aastypes.NewSubmodel("urn:sm:target")
	var seedCalls []string
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		seedCalls = append(seedCalls, submodelID)
		return targetSM, nil
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	// First BEE observes urn:sm:target at path "PathA" -- seeds successfully.
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:s1", "urn:sm:target", "PathA", "ta")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if len(seedCalls) != 1 {
		t.Fatalf("seedCalls after first registration = %v, want exactly 1", seedCalls)
	}

	// A second, different submodel's BEE observes the same target at a new
	// path -- must trigger its own seed read, even though urn:sm:target
	// already has a cache entry (for PathA).
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:s2", "urn:sm:target", "PathB", "tb")},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}
	deadline = time.After(5 * time.Second)
	for st.storedLen() < 2 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 2", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if len(seedCalls) != 2 {
		t.Fatalf("seedCalls after second registration = %v, want exactly 2 (new path must trigger its own seed)", seedCalls)
	}
	if _, ok := cache.Get("SubmodelElement", "urn:sm:target", "PathB"); !ok {
		t.Error("expected the new path's registration to be seeded")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_NilSeedReader_NoPanicCrossSubmodelStaysMissing pins that a nil
// SeedReader (default) is a complete no-op: a cross-submodel registration's
// cache entry simply stays missing, no panic, same as before the seed read
// existed.
func TestRun_NilSeedReader_NoPanicCrossSubmodelStaysMissing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:target", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if _, ok := cache.Get("Submodel", "urn:sm:target", ""); ok {
		t.Error("expected the cross-submodel target to stay cache-missing with SeedReader nil")
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_SeedReader_TimesOutInsteadOfBlockingForever pins that a slow
// SeedReader is bounded by SeedReadTimeout: applyCache runs inline in Run's
// loop, so an unbounded seed read would stall every subsequent stream item
// (and the Applied watermark) behind it.
func TestRun_SeedReader_TimesOutInsteadOfBlockingForever(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	seedReader := func(ctx context.Context, submodelID string) (aastypes.ISubmodel, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader, SeedReadTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:containing", "urn:sm:target", "", "t1")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}

	deadline := time.After(2 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1 (seed read should have timed out, not blocked forever)", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	cancel()
	awaitErr(t, errCh)
}

// TestRun_TargetsOwnEvent_ClearsSeedAttempted_SoNewPathGetsSeeded pins that a
// target's own SmCreated/SmUpdated clears its seedAttempted marker: after one
// failed seed attempt for a target, followed by the target's own event
// (which populates the cache for registrations known at that point), a *new*
// registration path added afterward on that same target must still get its
// own seed read -- seedAttempted must not permanently suppress it just
// because an earlier attempt failed before the target ever appeared.
func TestRun_TargetsOwnEvent_ClearsSeedAttempted_SoNewPathGetsSeeded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{token: []byte("scan-token")}
	src := newFakeSource()
	st := &memStore{}
	cache := NewObservedCache()

	targetSM := aastypes.NewSubmodel("urn:sm:target")
	callsForSecondAttempt := 0
	seedReader := func(_ context.Context, submodelID string) (aastypes.ISubmodel, error) {
		callsForSecondAttempt++
		if callsForSecondAttempt == 1 {
			return nil, errors.New("target not found yet")
		}
		return targetSM, nil
	}

	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(), Cache: cache,
		SeedReader: seedReader,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	// First BEE observes urn:sm:target at PathA, before the target exists --
	// the seed read fails and marks seedAttempted.
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:s1", "urn:sm:target", "PathA", "ta")},
		Checkpoint: mirror.Checkpoint("cp-1"),
	}
	// The target finally arrives on its own -- must clear seedAttempted for it.
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: targetSM},
		Checkpoint: mirror.Checkpoint("cp-2"),
	}
	// A second, later BEE registers a *new* path on the same target.
	src.items <- mirror.StreamItem{
		Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithCrossBEE("urn:sm:s2", "urn:sm:target", "PathB", "tb")},
		Checkpoint: mirror.Checkpoint("cp-3"),
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 3 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 3", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if _, ok := cache.Get("SubmodelElement", "urn:sm:target", "PathB"); !ok {
		t.Error("expected the new path registered after the target's own event to be seeded, not permanently suppressed by an earlier failed attempt")
	}

	cancel()
	awaitErr(t, errCh)
}

func TestRun_DeleteBarrierTimeout_ProceedsAndCounts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sc := &fakeScanner{
		token: []byte("scan-token"),
		elems: []scanner.DiscoveredEventElement{mkElem("urn:sm:del", "Prop_A", "t1")},
	}
	src := newFakeSource()
	st := &memStore{}
	pipelineRouted := NewWatermark(numericCompare)
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: sc, Source: src, Store: st, Index: NewIndex(),
		PipelineRouted: pipelineRouted, DeleteBarrierTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	ix := m.cfg.Index

	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"), "t1")

	src.items <- mirror.StreamItem{
		Event: &event.SubmodelEvent{
			Type:     event.SmDeleted,
			Submodel: submodelWithBEE("urn:sm:del", "Prop_A", "t1"),
		},
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   "200",
	}

	deadline := time.After(5 * time.Second)
	for st.storedLen() < 1 {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want 1 (removal must proceed after timeout)", st.storedLen())
		case <-time.After(10 * time.Millisecond):
		}
	}
	assertTopics(t, ix.Lookup("urn:sm:del", "Prop_A"))
	if got := m.DeleteBarrierTimeoutCount(); got != 1 {
		t.Errorf("DeleteBarrierTimeoutCount() = %d, want 1", got)
	}

	cancel()
	awaitErr(t, errCh)
}
