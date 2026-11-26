//go:build integration

package mqtt

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestPublisher_Integration_Encodings starts a Mosquitto broker, subscribes to
// the configured topic, publishes an AAS create event with both EncodingJSON
// and EncodingJSONBlob, and verifies each wire format arrives on the broker:
// json embeds the AAS object natively, json+blob wraps it as a Blob.
//
// Two important MQTT properties shape the test:
//   - The subscriber is connected and subscribed BEFORE Publish is called.
//     MQTT delivers a message only to clients subscribed at the moment of
//     publication (non-retained messages), so order matters.
//   - The publisher uses QoS 1 (DefaultQoS): the broker acknowledges each
//     publish, so Publish returns only once the message was accepted.
func TestPublisher_Integration_Encodings(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)

	sem := event.ChangeTypeSemantics{
		Created: event.IRIChangeTypeCreated,
		Updated: event.IRIChangeTypeUpdated,
		Deleted: event.IRIChangeTypeDeleted,
	}
	ev := &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:integration:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Now().UTC(),
	}

	t.Run("json encoding embeds payload as native object", func(t *testing.T) {
		const topic = "pub-integration/json"

		p, err := New(Config{
			URL:       url,
			Topic:     topic,
			QoS:       DefaultQoS,
			Encoding:  EncodingJSON,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		// Subscribe before publishing so the message is not lost (no backfill
		// for non-retained MQTT messages).
		ch, unsub := itest.SubscribeMQTT(t, url, topic)
		defer unsub()

		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		var data []byte
		select {
		case data = <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("no message on topic %q within 10s", topic)
		}

		var raw map[string]json.RawMessage
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatalf("message data is not valid JSON: %v", err)
		}
		payloadField, ok := raw["payload"]
		if !ok {
			t.Fatal("message data has no \"payload\" field")
		}
		if payloadField[0] != '{' {
			t.Errorf("json mode: payload field starts with %q, want '{' (native embedded object)", payloadField[0])
		}
	})

	t.Run("json+blob encoding wraps payload as Blob", func(t *testing.T) {
		const topic = "pub-integration/jsonblob"

		p, err := New(Config{
			URL:       url,
			Topic:     topic,
			QoS:       DefaultQoS,
			Encoding:  EncodingJSONBlob,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		ch, unsub := itest.SubscribeMQTT(t, url, topic)
		defer unsub()

		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		var data []byte
		select {
		case data = <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("no message on topic %q within 10s", topic)
		}

		var raw map[string]json.RawMessage
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatalf("message data is not valid JSON: %v", err)
		}
		payloadField, ok := raw["payload"]
		if !ok {
			t.Fatal("message data has no \"payload\" field")
		}
		if payloadField[0] != '{' {
			t.Errorf("json+blob mode: payload field starts with %q, want '{' (Blob object)", payloadField[0])
		}

		var blob struct {
			ContentType string `json:"contentType"`
			Value       string `json:"value"`
		}
		if err := json.Unmarshal(payloadField, &blob); err != nil {
			t.Fatalf("payload is not a valid Blob object: %v", err)
		}
		if blob.ContentType != "application/json" {
			t.Errorf("payload.contentType = %q, want %q", blob.ContentType, "application/json")
		}
		decoded, err := base64.StdEncoding.DecodeString(blob.Value)
		if err != nil {
			t.Fatalf("payload.value is not valid base64: %v", err)
		}
		var aasObj map[string]interface{}
		if err := json.Unmarshal(decoded, &aasObj); err != nil {
			t.Fatalf("decoded payload.value is not valid JSON: %v", err)
		}
		if aasObj["id"] != "urn:aas:integration:1" {
			t.Errorf("decoded payload id = %v, want %q", aasObj["id"], "urn:aas:integration:1")
		}
	})

	// QoS 0 path: Publish returns as soon as the packet is handed to the
	// broker (no PUBACK wait). The message must still arrive — proving the
	// QoS-0 branch is wired through to the broker.
	t.Run("qos 0 delivers without ack wait", func(t *testing.T) {
		const topic = "pub-integration/qos0"

		p, err := New(Config{
			URL:       url,
			Topic:     topic,
			QoS:       0,
			Encoding:  EncodingJSON,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		ch, unsub := itest.SubscribeMQTT(t, url, topic)
		defer unsub()

		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("no message on topic %q within 10s", topic)
		}
	})
}

// TestPublisher_Integration_PublishTo verifies the per-message topic path
// against a real broker: PublishTo delivers to the routed topic, not the
// publisher's configured default topic.
func TestPublisher_Integration_PublishTo(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)

	p, err := New(Config{
		URL:   url,
		Topic: "aas/events",
		QoS:   1,
		Semantics: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	routedCh, cleanupRouted := itest.SubscribeMQTT(t, url, "bee/routed")
	defer cleanupRouted()
	defaultCh, cleanupDefault := itest.SubscribeMQTT(t, url, "aas/events")
	defer cleanupDefault()

	ev := &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:routed:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Now().UTC(),
	}
	if err := p.PublishTo(ctx, "bee/routed", ev, event.Envelope{}); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}

	select {
	case data := <-routedCh:
		var payload event.IDTAEventPayload
		if err := json.Unmarshal(data, &payload); err != nil {
			t.Fatalf("routed message is not valid IDTA JSON: %v", err)
		}
		if got := event.ObservableReferenceID(payload.ObservableReference); got != "urn:aas:routed:1" {
			t.Errorf("ObservableReference = %s, want urn:aas:routed:1", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no message on routed topic within 10s")
	}

	select {
	case <-defaultCh:
		t.Error("default topic received the routed event")
	case <-time.After(2 * time.Second):
		// expected: nothing on the default topic
	}
}
