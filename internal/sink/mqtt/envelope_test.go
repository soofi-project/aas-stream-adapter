package mqtt

import (
	"context"
	"encoding/json"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

func beeSource() aastypes.IReference {
	return aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesBasicEventElement, "OnChange"),
	})
}

func decodeWire(t *testing.T, raw []byte) event.IDTAEventPayload {
	t.Helper()
	var p event.IDTAEventPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatalf("wire is not an EventPayload: %v", err)
	}
	return p
}

// Part 1 EventPayload.topic is the topic the event is delivered to: the
// configured default for Publish, the routed messageTopic for PublishTo.
func TestPayloadTopicIsTheDeliveryTopic(t *testing.T) {
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 1)
	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := decodeWire(t, fake.calls[0].payload).Topic; got != "aas/events" {
		t.Errorf("payload topic = %q, want the default %q", got, "aas/events")
	}

	fake = &fakePublisher{}
	p = testPublisher(fake, jsonEncoder, 1)
	if err := p.PublishTo(context.Background(), "bee/topic", sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}
	if got := decodeWire(t, fake.calls[0].payload).Topic; got != "bee/topic" {
		t.Errorf("payload topic = %q, want the routed %q", got, "bee/topic")
	}
}

// The envelope's source and commit id reach the wire.
func TestEnvelopeReachesTheWire(t *testing.T) {
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 1)
	env := event.Envelope{CommitID: "0/16B3748", Source: beeSource()}
	if err := p.PublishTo(context.Background(), "bee/topic", sampleEvent(), env); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}
	got := decodeWire(t, fake.calls[0].payload)
	if got.CommitID != "0/16B3748" {
		t.Errorf("commitId = %q, want the envelope's", got.CommitID)
	}
	if id := event.ObservableReferenceID(got.Source); id != "urn:sm:1/OnChange" {
		t.Errorf("source = %v, want the BEE", got.Source)
	}
}
