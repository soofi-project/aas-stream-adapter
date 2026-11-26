package kafka

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeWriter records the messages written and can be primed to fail, so the
// publisher's mapping/key/error behaviour is testable without a real broker.
type fakeWriter struct {
	msgs   []kafkago.Message
	err    error
	closed bool
}

func (f *fakeWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, msgs...)
	return nil
}

func (f *fakeWriter) Close() error {
	f.closed = true
	return nil
}

func testPublisher(w messageWriter) *Publisher {
	return &Publisher{
		w:     w,
		topic: "aas-events",
		enc:   jsonEncoder,
		sem: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
		log: slog.Default(),
	}
}

func sampleEvent() *event.AasEvent {
	return &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
}

// The Kafka message key must be the changed entity's id (ObservableReference)
// so all changes to one entity hash to the same partition and stay ordered.
func TestPublishUsesObservableReferenceAsKey(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(w.msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(w.msgs))
	}
	if got := string(w.msgs[0].Key); got != "urn:aas:1" {
		t.Errorf("message key = %q, want entity id %q", got, "urn:aas:1")
	}
}

// The message value is the IDTA wire-format payload encoded as JSON.
func TestPublishEncodesIDTAPayloadAsJSON(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var got event.IDTAEventPayload
	if err := json.Unmarshal(w.msgs[0].Value, &got); err != nil {
		t.Fatalf("message value is not valid IDTA JSON: %v", err)
	}
	if got.ChangeType != event.IRIChangeTypeCreated {
		t.Errorf("SourceSemanticID = %q, want created IRI", got.SourceSemanticID)
	}
	if got := event.ObservableReferenceID(got.ObservableReference); got != "urn:aas:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:1", got)
	}
}

// The encoded payload field must be a native nested JSON object, not a
// Base64 string (encoding/json's default for a []byte field) — regression
// test for the double-encoding bug where IDTAEventPayload.Payload was
// pre-marshaled to []byte before the envelope was marshaled.
func TestPublishEmbedsPayloadAsNestedJSONNotBase64(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(w.msgs[0].Value, &raw); err != nil {
		t.Fatalf("message value is not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("message value has no \"payload\" field")
	}
	if got := payloadField[0]; got != '{' {
		t.Errorf("payload field starts with %q, want '{' (nested object, not a Base64 string)", got)
	}
}

// A broker write failure must be surfaced (wrapped) so the pipeline stops and
// the checkpoint is not advanced.
func TestPublishReturnsWriterError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	p := testPublisher(&fakeWriter{err: wantErr})

	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Publish error = %v, want it to wrap %v", err, wantErr)
	}
}

func TestNameIncludesTopic(t *testing.T) {
	p := testPublisher(&fakeWriter{})
	if got := p.Name(); !strings.Contains(got, "aas-events") {
		t.Errorf("Name() = %q, want it to include the topic", got)
	}
}

func TestCloseClosesWriter(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !w.closed {
		t.Error("Close did not close the underlying writer")
	}
}

func TestNewRequiresURLAndTopic(t *testing.T) {
	if _, err := New(Config{Topic: "t"}); err == nil {
		t.Error("expected error when URL is empty")
	}
	if _, err := New(Config{URL: "localhost:9092"}); err == nil {
		t.Error("expected error when Topic is empty")
	}
}

func TestNewRejectsUnknownEncoding(t *testing.T) {
	_, err := New(Config{URL: "localhost:9092", Topic: "t", Encoding: "xml"})
	if err == nil || !strings.Contains(err.Error(), "unknown encoding") {
		t.Fatalf("expected unknown-encoding error, got %v", err)
	}
}

func TestNewAcceptsJSONBlobEncoding(t *testing.T) {
	p, err := New(Config{URL: "localhost:9092", Topic: "t", Encoding: EncodingJSONBlob})
	if err != nil {
		t.Fatalf("New with json+blob encoding: %v", err)
	}
	defer p.Close()
}

// The json+blob encoding wraps the payload field as a Blob object with a
// contentType and a base64-encoded JSON value, rather than embedding it as a
// native JSON object. This lets consumers detect the encoding from the
// contentType field and decode accordingly.
func TestPublishEncodesIDTAPayloadAsJSONBlob(t *testing.T) {
	w := &fakeWriter{}
	p := &Publisher{
		w:     w,
		topic: "aas-events",
		enc:   jsonBlobEncoder,
		sem: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
		log: slog.Default(),
	}

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(w.msgs[0].Value, &raw); err != nil {
		t.Fatalf("message value is not valid JSON: %v", err)
	}

	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("message value has no \"payload\" field")
	}
	// In json+blob mode the payload field must be a JSON object (Blob), not a
	// string (Base64 would be quoted) and not a nested AAS object directly.
	if got := payloadField[0]; got != '{' {
		t.Errorf("payload field starts with %q, want '{' (Blob object)", got)
	}

	var blob struct {
		ContentType string `json:"contentType"`
		Value       string `json:"value"`
	}
	if err := json.Unmarshal(payloadField, &blob); err != nil {
		t.Fatalf("payload field is not a valid Blob object: %v", err)
	}
	if blob.ContentType != "application/json" {
		t.Errorf("payload.contentType = %q, want %q", blob.ContentType, "application/json")
	}
	if blob.Value == "" {
		t.Error("payload.value is empty, want base64-encoded JSON bytes")
	}

	// Decoding the value must yield valid JSON with the AAS object.
	decoded, err := base64.StdEncoding.DecodeString(blob.Value)
	if err != nil {
		t.Fatalf("payload.value is not valid base64: %v", err)
	}
	var aasObj map[string]interface{}
	if err := json.Unmarshal(decoded, &aasObj); err != nil {
		t.Fatalf("decoded payload.value is not valid JSON: %v", err)
	}
	if aasObj["id"] != "urn:aas:1" {
		t.Errorf("decoded payload id = %v, want %q", aasObj["id"], "urn:aas:1")
	}
}

// jsonStringEncoder and jsonBase64Encoder must both emit payload as a JSON
// string (never an object), differing only in whether that string is the
// raw JSON text or its base64 encoding.
func TestJSONStringAndBase64EncodersEmitStringPayload(t *testing.T) {
	p := event.IDTAEventPayload{
		ObservableReference: event.ModelReference("Submodel", "urn:sm:1"),
		Timestamp:           time.Unix(1700000000, 0).UTC(),
		Payload:             map[string]any{"idShort": "Prop1", "modelType": "Property"},
	}

	stringWire, err := jsonStringEncoder(p)
	if err != nil {
		t.Fatalf("jsonStringEncoder: %v", err)
	}
	var stringEnv struct {
		Payload *string `json:"payload"`
	}
	if err := json.Unmarshal(stringWire, &stringEnv); err != nil {
		t.Fatalf("json+string envelope is not valid JSON: %v", err)
	}
	if stringEnv.Payload == nil || (*stringEnv.Payload)[0] != '{' {
		t.Errorf("json+string payload = %v, want JSON text starting with '{'", stringEnv.Payload)
	}
	var decodedString map[string]any
	if err := json.Unmarshal([]byte(*stringEnv.Payload), &decodedString); err != nil {
		t.Fatalf("json+string payload is not valid JSON text: %v", err)
	}
	if decodedString["modelType"] != "Property" {
		t.Errorf("json+string decoded modelType = %v, want Property", decodedString["modelType"])
	}

	base64Wire, err := jsonBase64Encoder(p)
	if err != nil {
		t.Fatalf("jsonBase64Encoder: %v", err)
	}
	var base64Env struct {
		Payload *string `json:"payload"`
	}
	if err := json.Unmarshal(base64Wire, &base64Env); err != nil {
		t.Fatalf("json+base64 envelope is not valid JSON: %v", err)
	}
	if base64Env.Payload == nil {
		t.Fatal("json+base64 payload is nil")
	}
	decodedBytes, err := base64.StdEncoding.DecodeString(*base64Env.Payload)
	if err != nil {
		t.Fatalf("json+base64 payload is not valid base64: %v", err)
	}
	var decodedBase64 map[string]any
	if err := json.Unmarshal(decodedBytes, &decodedBase64); err != nil {
		t.Fatalf("decoded json+base64 payload is not valid JSON: %v", err)
	}
	if decodedBase64["modelType"] != "Property" {
		t.Errorf("json+base64 decoded modelType = %v, want Property", decodedBase64["modelType"])
	}
}

func TestJSONStringAndBase64EncodersOmitPayloadForDeletes(t *testing.T) {
	p := event.IDTAEventPayload{
		ObservableReference: event.ModelReference("Submodel", "urn:sm:1"),
		Timestamp:           time.Unix(1700000000, 0).UTC(),
	}
	for _, enc := range []struct {
		name string
		fn   encoder
	}{{"json+string", jsonStringEncoder}, {"json+base64", jsonBase64Encoder}} {
		data, err := enc.fn(p)
		if err != nil {
			t.Fatalf("%s: %v", enc.name, err)
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatalf("%s: envelope is not valid JSON: %v", enc.name, err)
		}
		if _, ok := raw["payload"]; ok {
			t.Errorf("%s: payload field must be absent for delete events", enc.name)
		}
	}
}

// For delete events in json mode there is no payload — the field must be
// absent (IDTAEventPayload.Payload has omitempty so nil marshals to nothing).
func TestJSONEncoderOmitsPayloadForDeletes(t *testing.T) {
	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(w.msgs[0].Value, &raw); err != nil {
		t.Fatalf("message value is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json mode")
	}
}

// For delete events there is no payload — the Blob field must be absent.
func TestJSONBlobEncoderOmitsPayloadForDeletes(t *testing.T) {
	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	w := &fakeWriter{}
	p := &Publisher{
		w:     w,
		topic: "aas-events",
		enc:   jsonBlobEncoder,
		sem: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
		log: slog.Default(),
	}

	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(w.msgs[0].Value, &raw); err != nil {
		t.Fatalf("message value is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json+blob mode")
	}
}

func TestNewRejectsInvalidAcks(t *testing.T) {
	_, err := New(Config{URL: "localhost:9092", Topic: "t", Acks: "sometimes"})
	if err == nil || !strings.Contains(err.Error(), "acks") {
		t.Fatalf("expected invalid-acks error, got %v", err)
	}
}

// New must produce a usable publisher (kafka-go connects lazily, so this does
// no network I/O) whose Name reflects the configured topic.
func TestNewSucceeds(t *testing.T) {
	p, err := New(Config{URL: "localhost:9092,localhost:9093", Topic: "aas-events"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	if !strings.Contains(p.Name(), "aas-events") {
		t.Errorf("Name() = %q, want it to include the topic", p.Name())
	}
}

// kafka-go's Writer defaults AllowAutoTopicCreation to false, so a fresh
// event topic that hasn't been pre-created (unlike the checkpoint topic,
// which is created explicitly) fails every Publish with "Unknown Topic Or
// Partition" forever. New must opt in.
func TestNewAllowsAutoTopicCreation(t *testing.T) {
	p, err := New(Config{URL: "localhost:9092", Topic: "aas-events"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	w, ok := p.w.(*kafkago.Writer)
	if !ok {
		t.Fatalf("Publisher.w is %T, want *kafkago.Writer", p.w)
	}
	if !w.AllowAutoTopicCreation {
		t.Error("Writer.AllowAutoTopicCreation = false, want true so the event topic is created on first publish")
	}
}

// The writer no longer carries a topic (kafka-go forbids per-message topics
// otherwise), so Publish must stamp the configured default topic on each
// message.
func TestPublishSetsDefaultTopicOnMessage(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := w.msgs[0].Topic; got != "aas-events" {
		t.Errorf("message topic = %q, want %q", got, "aas-events")
	}
}

// PublishTo writes to the given topic instead of the configured default.
func TestPublishToOverridesTopic(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.PublishTo(context.Background(), "bee-topic", sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}
	if got := w.msgs[0].Topic; got != "bee-topic" {
		t.Errorf("message topic = %q, want %q", got, "bee-topic")
	}
	if got := string(w.msgs[0].Key); got != "urn:aas:1" {
		t.Errorf("message key = %q, want entity id %q", got, "urn:aas:1")
	}
}

// kafka-go's client-side MessageTooLargeError and the broker's MESSAGE_TOO_LARGE
// (also inside WriteErrors) both become the typed error naming the setting.
func TestPublishMapsMessageTooLarge(t *testing.T) {
	cases := map[string]error{
		"client":       kafkago.MessageTooLargeError{},
		"broker":       kafkago.MessageSizeTooLarge,
		"write errors": kafkago.WriteErrors{kafkago.MessageSizeTooLarge},
	}
	for name, werr := range cases {
		t.Run(name, func(t *testing.T) {
			p := testPublisher(&fakeWriter{err: werr})
			p.maxBytes = 1 << 20

			err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
			var tl *mirror.EventTooLargeError
			if !errors.Is(err, mirror.ErrEventTooLarge) || !errors.As(err, &tl) {
				t.Fatalf("Publish error = %v, want mirror.EventTooLargeError", err)
			}
			wantLimit := 0 // a broker rejection reports no limit
			if name == "client" {
				wantLimit = 1 << 20
			}
			if tl.Limit != wantLimit || !strings.Contains(tl.Hint, "SINK_KAFKA_MAX_MESSAGE_BYTES") {
				t.Errorf("error fields = %+v, want limit %d", tl, wantLimit)
			}
		})
	}
}

func TestPublishLeavesOtherWriteErrorsUntyped(t *testing.T) {
	p := testPublisher(&fakeWriter{err: errors.New("broker down")})
	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); errors.Is(err, mirror.ErrEventTooLarge) {
		t.Fatalf("unrelated error was typed as too large: %v", err)
	}
}

func TestLoadMaxMessageBytes(t *testing.T) {
	t.Setenv("SINK_KAFKA_MAX_MESSAGE_BYTES", "")
	if n, err := LoadMaxMessageBytes(); err != nil || n != DefaultMaxMessageBytes {
		t.Errorf("unset: got %d, %v; want default", n, err)
	}
	t.Setenv("SINK_KAFKA_MAX_MESSAGE_BYTES", "2097152")
	if n, err := LoadMaxMessageBytes(); err != nil || n != 2097152 {
		t.Errorf("set: got %d, %v; want 2097152", n, err)
	}
	for _, bad := range []string{"0", "-5", "10MB"} {
		t.Setenv("SINK_KAFKA_MAX_MESSAGE_BYTES", bad)
		if _, err := LoadMaxMessageBytes(); err == nil {
			t.Errorf("%q accepted, want an error", bad)
		}
	}
}
