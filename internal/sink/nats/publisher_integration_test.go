//go:build integration

package nats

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

// TestPublisher_Integration_Encodings starts a NATS server, publishes an AAS
// create event with both EncodingJSON and EncodingJSONBlob, and verifies that
// each wire format is correct: json embeds the AAS object natively, json+blob
// wraps it as a Blob.
func TestPublisher_Integration_Encodings(t *testing.T) {
	ctx := context.Background()
	url := itest.StartNATS(ctx, t)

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
		const subject = "pub-integration-json"

		p, err := New(Config{
			URL:       url,
			Subject:   subject,
			Encoding:  EncodingJSON,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		itest.Eventually(t, 15*time.Second, func() error {
			return p.EnsureStream(ctx)
		})

		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		data := itest.FindNATSMessage(t, url, subject, 10*time.Second)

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
		const subject = "pub-integration-jsonblob"

		p, err := New(Config{
			URL:       url,
			Subject:   subject,
			Encoding:  EncodingJSONBlob,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		itest.Eventually(t, 15*time.Second, func() error {
			return p.EnsureStream(ctx)
		})

		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		data := itest.FindNATSMessage(t, url, subject, 10*time.Second)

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
}

// TestPublisher_Integration_PublishTo verifies the per-message subject path
// against a real JetStream server: PublishTo publishes to a routed subject
// (covered by its own pre-provisioned stream, as the wiring must ensure)
// while the publisher's configured default subject stays untouched.
func TestPublisher_Integration_PublishTo(t *testing.T) {
	ctx := context.Background()
	url := itest.StartNATS(ctx, t)

	sem := event.ChangeTypeSemantics{
		Created: event.IRIChangeTypeCreated,
		Updated: event.IRIChangeTypeUpdated,
		Deleted: event.IRIChangeTypeDeleted,
	}

	// Provision the routed subject's stream by constructing a throwaway
	// publisher on it — the equivalent of the destination provisioning the
	// bridge wiring will perform.
	routed, err := New(Config{URL: url, Subject: "bee.routed", Semantics: sem})
	if err != nil {
		t.Fatalf("New (routed): %v", err)
	}
	if err := routed.EnsureStream(ctx); err != nil {
		t.Fatalf("EnsureStream (routed): %v", err)
	}
	routed.Close()

	p, err := New(Config{URL: url, Subject: "aas-events", Semantics: sem})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	if err := p.EnsureStream(ctx); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}

	ev := &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:routed:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Now().UTC(),
	}
	if err := p.PublishTo(ctx, "bee.routed", ev, event.Envelope{}); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}

	data := itest.FindNATSMessage(t, url, "bee.routed", 10*time.Second)
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("routed message is not valid IDTA JSON: %v", err)
	}
	if got := event.ObservableReferenceID(payload.ObservableReference); got != "urn:aas:routed:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:routed:1", got)
	}
}
