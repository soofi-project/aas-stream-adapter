package route

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// syncBuffer is a bytes.Buffer safe for the Run goroutine writing and the
// test reading.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// waitStored waits until st holds n checkpoints.
func waitStored(t *testing.T, st *memStore, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for st.storedLen() < n {
		select {
		case <-deadline:
			t.Fatalf("stored %d checkpoints, want %d", st.storedLen(), n)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// A checkpoint-only item is stored and confirmed silently; an item without an
// event that is not checkpoint-only still warns.
func TestRun_CheckpointOnlyItemDoesNotWarn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var logs syncBuffer
	src := newFakeSource()
	st := &memStore{}
	m, err := NewMaintainer(MaintainerConfig{
		Scanner: &fakeScanner{token: []byte("scan-token")}, Source: src, Store: st, Index: NewIndex(),
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("NewMaintainer: %v", err)
	}
	errCh := runMaintainer(ctx, m)
	awaitReady(t, m, errCh)

	src.items <- mirror.StreamItem{CheckpointOnly: true, Checkpoint: mirror.Checkpoint("cp-quiet")}
	waitStored(t, st, 1)
	if strings.Contains(logs.String(), "nil event") {
		t.Errorf("checkpoint-only item logged a warning:\n%s", logs.String())
	}
	// ConfirmCheckpoint runs just after Store: wait for it rather than race.
	deadline := time.After(5 * time.Second)
	for len(src.confirmedCheckpoints()) < 1 {
		select {
		case <-deadline:
			t.Fatal("checkpoint-only item was not confirmed")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if got := src.confirmedCheckpoints(); len(got) != 1 || got[0] != "cp-quiet" {
		t.Errorf("confirmed = %v, want [cp-quiet]", got)
	}

	src.items <- mirror.StreamItem{Checkpoint: mirror.Checkpoint("cp-broken")}
	waitStored(t, st, 2)
	if got := strings.Count(logs.String(), "nil event"); got != 1 {
		t.Errorf("%d nil-event warnings, want 1 (for the item that is not checkpoint-only):\n%s", got, logs.String())
	}

	cancel()
	awaitErr(t, errCh)
}

// Applied for a commit whose end a source never marked: without pending
// deletes it advances at the next commit's end, whose CommitID covers the
// unmarked one; with a pending delete it advances on the next commit's first
// item.
func TestRun_AppliedWithoutEndMarker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first *event.SubmodelEvent
		// coveredOnNextFirstItem: Applied reaches 200 on commit 300's first
		// item already.
		coveredOnNextFirstItem bool
	}{
		{"no pending deletes", &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:1", "P", "t")}, false},
		{"pending delete", &event.SubmodelEvent{Type: event.SmDeleted, Submodel: submodelWithBEE("urn:sm:1", "P", "t")}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			src := newFakeSource()
			st := &memStore{}
			applied := NewWatermark(numericCompare)
			routed := NewWatermark(numericCompare)
			routed.Advance("999") // the pipeline is ahead: deletes never wait
			m, err := NewMaintainer(MaintainerConfig{
				Scanner: &fakeScanner{token: []byte("scan-token"), seedCommitID: "100"},
				Source:  src, Store: st, Index: NewIndex(), Applied: applied, PipelineRouted: routed,
			})
			if err != nil {
				t.Fatalf("NewMaintainer: %v", err)
			}
			errCh := runMaintainer(ctx, m)
			awaitReady(t, m, errCh)

			reached := func(id string) bool {
				return applied.Await(context.Background(), id, 50*time.Millisecond) == nil
			}

			// Commit 200, end never marked.
			src.items <- mirror.StreamItem{Event: tc.first, Checkpoint: mirror.Checkpoint("cp-1"), CommitID: "200", MoreInCommit: true}
			waitStored(t, st, 1)
			if reached("200") {
				t.Fatal("Applied reached 200 before its commit could be known complete")
			}

			// Commit 300's first item.
			src.items <- mirror.StreamItem{
				Event:      &event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelWithBEE("urn:sm:2", "P", "t")},
				Checkpoint: mirror.Checkpoint("cp-2"), CommitID: "300", MoreInCommit: true,
			}
			waitStored(t, st, 2)
			if got := reached("200"); got != tc.coveredOnNextFirstItem {
				t.Fatalf("Applied reached 200 on commit 300's first item = %v, want %v", got, tc.coveredOnNextFirstItem)
			}
			if reached("300") {
				t.Fatal("Applied reached 300 before commit 300's end")
			}

			// Commit 300's end.
			src.items <- mirror.StreamItem{CheckpointOnly: true, Checkpoint: mirror.Checkpoint("cp-3"), CommitID: "300"}
			waitStored(t, st, 3)
			if !reached("300") || !reached("200") {
				t.Fatal("Applied did not reach 300 (and with it 200) at commit 300's end")
			}

			cancel()
			if err := awaitErr(t, errCh); err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v", err)
			}
		})
	}
}
