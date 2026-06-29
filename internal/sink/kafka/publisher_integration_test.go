//go:build integration

package kafka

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

// TestPublisher_Integration_Encodings publishes an AAS create event with both
// EncodingJSON and EncodingJSONBlob and verifies that each wire format is
// correct: json embeds the AAS object natively, json+blob wraps it as a Blob.
func TestPublisher_Integration_Encodings(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafka(ctx, t)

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
		const topic = "pub-integration-json"
		itest.CreateTopic(t, brokers, topic, 1)

		p, err := New(Config{
			URL:       brokers,
			Topic:     topic,
			Encoding:  EncodingJSON,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		itest.Eventually(t, 15*time.Second, func() error {
			return p.Publish(ctx, ev)
		})

		msg := itest.FindKafkaMessageByKey(t, brokers, topic, "urn:aas:integration:1", 10*time.Second)

		var raw map[string]json.RawMessage
		if err := json.Unmarshal(msg.Value, &raw); err != nil {
			t.Fatalf("message value is not valid JSON: %v", err)
		}
		payloadField, ok := raw["payload"]
		if !ok {
			t.Fatal("message value has no \"payload\" field")
		}
		if payloadField[0] != '{' {
			t.Errorf("json mode: payload field starts with %q, want '{' (native embedded object)", payloadField[0])
		}
	})

	t.Run("json+blob encoding wraps payload as Blob", func(t *testing.T) {
		const topic = "pub-integration-jsonblob"
		itest.CreateTopic(t, brokers, topic, 1)

		p, err := New(Config{
			URL:       brokers,
			Topic:     topic,
			Encoding:  EncodingJSONBlob,
			Semantics: sem,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		itest.Eventually(t, 15*time.Second, func() error {
			return p.Publish(ctx, ev)
		})

		msg := itest.FindKafkaMessageByKey(t, brokers, topic, "urn:aas:integration:1", 10*time.Second)

		var raw map[string]json.RawMessage
		if err := json.Unmarshal(msg.Value, &raw); err != nil {
			t.Fatalf("message value is not valid JSON: %v", err)
		}
		payloadField, ok := raw["payload"]
		if !ok {
			t.Fatal("message value has no \"payload\" field")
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
