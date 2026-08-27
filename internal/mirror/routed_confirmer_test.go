package mirror

import (
	"context"
	"errors"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// confirmingRouter is a Router that also implements RoutedConfirmer,
// recording every CommitID it was notified about, in order.
type confirmingRouter struct {
	confirmed []string
}

func (r *confirmingRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	return []RoutedEvent{{Event: ev}}, nil
}

func (r *confirmingRouter) ConfirmRouted(commitID string) {
	r.confirmed = append(r.confirmed, commitID)
}

var _ RoutedConfirmer = (*confirmingRouter)(nil)

// A Router implementing RoutedConfirmer is notified with the CommitID of
// every stream item once the pipeline has finished processing it — the
// signal the route index Maintainer awaits before removing a deleted
// submodel's registrations, so the removal never races ahead of the
// Pipeline's own routing of the same delete.
func TestRunConfirmsRoutedForNormalAndCheckpointOnlyItems(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "10_1"},
		{Checkpoint: Checkpoint("cp-2"), CheckpointOnly: true, CommitID: "10_2"},
	}}
	router := &confirmingRouter{}
	store := &memStore{}

	if err := Run(context.Background(), src, router, &recordingPublisher{}, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}

	if !equalStrings(router.confirmed, []string{"10_1", "10_2"}) {
		t.Errorf("confirmed = %v, want [10_1 10_2]", router.confirmed)
	}
}

// ConfirmRouted must not fire before the checkpoint has actually been
// stored: a failed Store means the commit is not yet durable, and a
// waiter (the Maintainer's deferred delete removal) must not be released
// on the strength of a store that never happened.
func TestRunDoesNotConfirmRoutedBeforeStoreSucceeds(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "10_1"},
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-2"), CommitID: "10_2"},
	}}
	router := &confirmingRouter{}
	store := &crashStore{failStoreAt: 2}

	if err := Run(context.Background(), src, router, &recordingPublisher{}, store, nil); !errors.Is(err, errStore) {
		t.Fatalf("Run error = %v, want errStore", err)
	}
	if !equalStrings(router.confirmed, []string{"10_1"}) {
		t.Errorf("confirmed = %v, want [10_1] — cp-2's store failed", router.confirmed)
	}
}

// A Router that does not implement RoutedConfirmer is unaffected: the
// pipeline must not require the hook.
func TestRunWithoutRoutedConfirmer(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "10_1"},
	}}
	store := &memStore{}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
}
