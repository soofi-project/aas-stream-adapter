package nats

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
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// fakeJSPublisher records published calls and can be primed to fail, so the
// publisher's mapping/encoding/error behaviour is testable without a real broker.
type fakeJSPublisher struct {
	calls []publishCall
	err   error
}

type publishCall struct {
	subj string
	data []byte
}

func (f *fakeJSPublisher) Publish(_ context.Context, subj string, data []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.calls = append(f.calls, publishCall{subj: subj, data: data})
	return &jetstream.PubAck{}, nil
}

func testPublisher(pub jsPublisher) *Publisher {
	return &Publisher{
		pub:     pub,
		subject: "aas-events",
		stream:  "AAS-EVENTS",
		enc:     jsonEncoder,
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

func TestPublishEncodesIDTAPayloadAsJSON(t *testing.T) {
	fake := &fakeJSPublisher{}
	p := testPublisher(fake)

	if err := p.Publish(context.Background(), sampleEvent(), "16B374D848"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("expected 1 published call, got %d", len(fake.calls))
	}
	var got event.IDTAEventPayload
	if err := json.Unmarshal(fake.calls[0].data, &got); err != nil {
		t.Fatalf("published data is not valid IDTA JSON: %v", err)
	}
	if got.SourceSemanticID != event.IRIChangeTypeCreated {
		t.Errorf("SourceSemanticID = %q, want created IRI", got.SourceSemanticID)
	}
	if got := event.ObservableReferenceID(got.ObservableReference); got != "urn:aas:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:1", got)
	}
	if got.CommitID != "16B374D848" {
		t.Errorf("CommitID = %q, want %q", got.CommitID, "16B374D848")
	}
}

func TestPublishEncodesIDTAPayloadAsJSONBlob(t *testing.T) {
	fake := &fakeJSPublisher{}
	p := &Publisher{
		pub:     fake,
		subject: "aas-events",
		stream:  "AAS-EVENTS",
		enc:     jsonBlobEncoder,
		sem: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
		log: slog.Default(),
	}

	if err := p.Publish(context.Background(), sampleEvent(), ""); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].data, &raw); err != nil {
		t.Fatalf("published data is not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("published data has no \"payload\" field")
	}
	if payloadField[0] != '{' {
		t.Errorf("payload field starts with %q, want '{' (Blob object)", payloadField[0])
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

// The blob envelope must carry the typed source Reference unchanged.
func TestJSONBlobEncoderRoundTripsSourceReference(t *testing.T) {
	src := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	data, err := jsonBlobEncoder(event.IDTAEventPayload{
		Source:              src,
		ObservableReference: event.ModelReference("Submodel", "urn:sm:1"),
		Timestamp:           time.Unix(1700000000, 0).UTC(),
	})
	if err != nil {
		t.Fatalf("jsonBlobEncoder: %v", err)
	}
	var got event.IDTAEventPayload
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("envelope is not valid JSON: %v", err)
	}
	if ref := event.ObservableReferenceID(got.Source); ref != "urn:sm:1/Evt" {
		t.Errorf("source = %v, want reference to the BEE", got.Source)
	}
}

func TestPublishUsesConfiguredSubject(t *testing.T) {
	fake := &fakeJSPublisher{}
	p := testPublisher(fake)

	if err := p.Publish(context.Background(), sampleEvent(), ""); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := fake.calls[0].subj; got != "aas-events" {
		t.Errorf("published to subject %q, want %q", got, "aas-events")
	}
}

func TestPublishReturnsPublisherError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	p := testPublisher(&fakeJSPublisher{err: wantErr})

	err := p.Publish(context.Background(), sampleEvent(), "")
	if !errors.Is(err, wantErr) {
		t.Fatalf("Publish error = %v, want it to wrap %v", err, wantErr)
	}
}

func TestJSONEncoderOmitsPayloadForDeletes(t *testing.T) {
	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	fake := &fakeJSPublisher{}
	p := testPublisher(fake)

	if err := p.Publish(context.Background(), deleteEvent, ""); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].data, &raw); err != nil {
		t.Fatalf("published data is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json mode")
	}
}

func TestJSONBlobEncoderOmitsPayloadForDeletes(t *testing.T) {
	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	fake := &fakeJSPublisher{}
	p := &Publisher{
		pub:     fake,
		subject: "aas-events",
		stream:  "AAS-EVENTS",
		enc:     jsonBlobEncoder,
		sem: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
		log: slog.Default(),
	}

	if err := p.Publish(context.Background(), deleteEvent, ""); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].data, &raw); err != nil {
		t.Fatalf("published data is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json+blob mode")
	}
}

func TestNameIncludesSubject(t *testing.T) {
	p := testPublisher(&fakeJSPublisher{})
	if got := p.Name(); !strings.Contains(got, "aas-events") {
		t.Errorf("Name() = %q, want it to include the subject", got)
	}
}

func TestNewRequiresURLAndSubject(t *testing.T) {
	if _, err := New(Config{Subject: "aas-events"}); err == nil {
		t.Error("expected error when URL is empty")
	}
	// Subject missing — URL points to unreachable server, error must mention
	// Subject requirement before attempting to connect.
	if _, err := New(Config{URL: "nats://localhost:4222"}); err == nil {
		t.Error("expected error when Subject is empty")
	}
}

func TestNewRejectsUnknownEncoding(t *testing.T) {
	_, err := New(Config{URL: "nats://localhost:4222", Subject: "t", Encoding: "xml"})
	if err == nil || !strings.Contains(err.Error(), "unknown encoding") {
		t.Fatalf("expected unknown-encoding error, got %v", err)
	}
}

// PublishTo publishes to the given subject instead of the configured default.
func TestPublishToOverridesSubject(t *testing.T) {
	fake := &fakeJSPublisher{}
	p := testPublisher(fake)

	if err := p.PublishTo(context.Background(), "bee.topic", sampleEvent(), ""); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}
	if got := fake.calls[0].subj; got != "bee.topic" {
		t.Errorf("published to subject %q, want %q", got, "bee.topic")
	}
}

// routedStreamName must produce valid JetStream stream names for arbitrary
// model-supplied messageTopics (JetStream forbids ".", "/", "*", ">", spaces
// in stream names) and must never map two distinct subjects to the same name —
// a shared name would let CreateOrUpdateStream re-point the stream and break
// acks for the earlier subject.
func TestRoutedStreamName(t *testing.T) {
	subjects := []string{
		"bee.itest.a",
		"factory/line1/temp", // MQTT-style topic from model data
		"a.b",
		"a-b", // must NOT collide with "a.b"
		"A.b", // must NOT collide with "a.b"
		"with space",
	}
	seen := map[string]string{}
	for _, subject := range subjects {
		name := routedStreamName(subject)
		if strings.ContainsAny(name, "./*> \t") {
			t.Errorf("routedStreamName(%q) = %q contains characters JetStream forbids", subject, name)
		}
		if prev, dup := seen[name]; dup {
			t.Errorf("routedStreamName maps both %q and %q to %q", prev, subject, name)
		}
		seen[name] = subject
	}
	if a, b := routedStreamName("x.y"), routedStreamName("x.y"); a != b {
		t.Errorf("routedStreamName is not deterministic: %q != %q", a, b)
	}
}
