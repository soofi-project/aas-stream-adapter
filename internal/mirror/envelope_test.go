package mirror

import (
	"context"
	"errors"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// envelopeRouter returns the event with a router-built envelope, as the
// BasicEventElement router does.
type envelopeRouter struct{ src aastypes.IReference }

func (r envelopeRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	return []RoutedEvent{{Event: ev, Envelope: event.Envelope{Source: r.src}, Topic: "bee/topic"}}, nil
}

// The pipeline hands the router's envelope to the publisher unchanged and
// stamps the commit identifier on it.
func TestRunPassesRouterEnvelopeAndStampsCommitID(t *testing.T) {
	src := aastypes.NewReference(aastypes.ReferenceTypesModelReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")})
	items := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "10_1"},
	}}
	pub := &recordingTopicPublisher{}
	if err := Run(context.Background(), items, envelopeRouter{src: src}, pub, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if len(pub.envs) != 1 {
		t.Fatalf("published %d events, want 1", len(pub.envs))
	}
	if got := pub.envs[0]; got.Source != src || got.CommitID != "10_1" {
		t.Errorf("envelope = %+v, want the router's source and commit id 10_1", got)
	}
}
