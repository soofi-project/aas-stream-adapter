package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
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

	if err := p.Publish(context.Background(), sampleEvent()); err != nil {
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

	if err := p.Publish(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var got event.IDTAEventPayload
	if err := json.Unmarshal(w.msgs[0].Value, &got); err != nil {
		t.Fatalf("message value is not valid IDTA JSON: %v", err)
	}
	if got.SourceSemanticID != event.IRIChangeTypeCreated {
		t.Errorf("SourceSemanticID = %q, want created IRI", got.SourceSemanticID)
	}
	if got.ObservableReference != "urn:aas:1" {
		t.Errorf("ObservableReference = %q, want %q", got.ObservableReference, "urn:aas:1")
	}
}

// The encoded payload field must be a native nested JSON object, not a
// Base64 string (encoding/json's default for a []byte field) — regression
// test for the double-encoding bug where IDTAEventPayload.Payload was
// pre-marshaled to []byte before the envelope was marshaled.
func TestPublishEmbedsPayloadAsNestedJSONNotBase64(t *testing.T) {
	w := &fakeWriter{}
	p := testPublisher(w)

	if err := p.Publish(context.Background(), sampleEvent()); err != nil {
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

	err := p.Publish(context.Background(), sampleEvent())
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

func TestNewRejectsUnsupportedEncoding(t *testing.T) {
	_, err := New(Config{URL: "localhost:9092", Topic: "t", Encoding: EncodingCBOR})
	if err == nil || !strings.Contains(err.Error(), "cbor") {
		t.Fatalf("expected cbor-not-implemented error, got %v", err)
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
