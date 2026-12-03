package mqtt

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// fakeToken implements paho.Token for unit tests. The Done channel is
// pre-populated so a test can model a completed, errored, or never-completing
// publish without touching a real broker.
type fakeToken struct {
	err    error
	done   chan struct{}
	result map[string]byte // SUBACK codes, for subscribe tokens
}

func (t *fakeToken) Wait() bool {
	<-t.done
	return true
}
func (t *fakeToken) WaitTimeout(d time.Duration) bool {
	select {
	case <-t.done:
		return true
	case <-time.After(d):
		return false
	}
}
func (t *fakeToken) Done() <-chan struct{} { return t.done }
func (t *fakeToken) Error() error          { return t.err }

// Result models paho.SubscribeToken.Result: the SUBACK code per topic.
func (t *fakeToken) Result() map[string]byte { return t.result }

// newDoneToken returns a Token whose flow has already completed successfully.
func newDoneToken() *fakeToken {
	d := make(chan struct{})
	close(d)
	return &fakeToken{done: d}
}

// fakePublisher records Publish calls and returns a primable token.
type fakePublisher struct {
	calls []publishCall
	token *fakeToken // returned on the next Publish; nil → completed success token
}

type publishCall struct {
	topic    string
	qos      byte
	retained bool
	payload  []byte
}

func (f *fakePublisher) Publish(topic string, qos byte, retained bool, payload any) paho.Token {
	if data, ok := payload.([]byte); ok {
		f.calls = append(f.calls, publishCall{topic: topic, qos: qos, retained: retained, payload: data})
	} else {
		// The publisher always passes []byte; record an empty payload so a
		// type mismatch surfaces as a failing assertion rather than a panic.
		f.calls = append(f.calls, publishCall{topic: topic, qos: qos, retained: retained})
	}
	if f.token != nil {
		return f.token
	}
	return newDoneToken()
}

func testPublisher(pub mqttPublisher, enc encoder, qos byte) *Publisher {
	return &Publisher{
		pub:   pub,
		rc:    testReconnector(&fakeConn{open: true}),
		topic: "aas/events",
		qos:   qos,
		enc:   enc,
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
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 1)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{CommitID: "16B374D848"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("expected 1 published call, got %d", len(fake.calls))
	}
	var got event.IDTAEventPayload
	if err := json.Unmarshal(fake.calls[0].payload, &got); err != nil {
		t.Fatalf("published payload is not valid IDTA JSON: %v", err)
	}
	if got.ChangeType != event.IRIChangeTypeCreated {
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
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonBlobEncoder, 1)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].payload, &raw); err != nil {
		t.Fatalf("published payload is not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("published payload has no \"payload\" field")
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

func TestPublishUsesConfiguredTopicAndQoS(t *testing.T) {
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 2)

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := fake.calls[0].topic; got != "aas/events" {
		t.Errorf("published to topic %q, want %q", got, "aas/events")
	}
	if got := fake.calls[0].qos; got != 2 {
		t.Errorf("published with QoS %d, want 2", got)
	}
	if got := fake.calls[0].retained; got {
		t.Errorf("published with retained=%v, want false (events are not retained)", got)
	}
}

func TestPublishReturnsTokenError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	// A token whose flow completed with an error.
	errToken := &fakeToken{err: wantErr, done: make(chan struct{})}
	close(errToken.done)
	fake := &fakePublisher{token: errToken}

	p := testPublisher(fake, jsonEncoder, 1)

	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Publish error = %v, want it to wrap %v", err, wantErr)
	}
}

// TestPublishHonorsContextCancellation proves Publish does not block forever
// when the broker never acknowledges: ctx cancellation wins the select and the
// event is reported as not delivered so the checkpoint is not advanced.
func TestPublishHonorsContextCancellation(t *testing.T) {
	// Token whose Done channel is never closed: models a broker that neither
	// acks nor errors. Publish must abort on ctx.Done() instead.
	neverDone := make(chan struct{})
	fake := &fakePublisher{token: &fakeToken{done: neverDone}}
	p := testPublisher(fake, jsonEncoder, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled → Publish must return immediately

	err := p.Publish(ctx, sampleEvent(), event.Envelope{})
	if err == nil {
		t.Fatal("Publish returned nil error, want a context-cancelled error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Publish error = %v, want it to wrap context.Canceled", err)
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

func TestJSONEncoderOmitsPayloadForDeletes(t *testing.T) {
	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 1)

	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].payload, &raw); err != nil {
		t.Fatalf("published payload is not valid JSON: %v", err)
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
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonBlobEncoder, 1)

	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(fake.calls[0].payload, &raw); err != nil {
		t.Fatalf("published payload is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json+blob mode")
	}
}

func TestNameIncludesTopic(t *testing.T) {
	p := testPublisher(&fakePublisher{}, jsonEncoder, 1)
	if got := p.Name(); !strings.Contains(got, "aas/events") {
		t.Errorf("Name() = %q, want it to include the topic", got)
	}
}

// TestNewRejectsInvalidConfig exercises the pre-connect validation paths.
// These run before any network I/O, so they are testable without a broker.
func TestNewRejectsInvalidConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"missing URL", Config{Topic: "t", QoS: 1}, "Config.URL is required"},
		{"missing Topic", Config{URL: "tcp://localhost:1883", QoS: 1}, "Config.Topic is required"},
		{"invalid QoS", Config{URL: "tcp://localhost:1883", Topic: "t", QoS: 3}, "invalid QoS"},
		{"unknown encoding", Config{URL: "tcp://localhost:1883", Topic: "t", QoS: 1, Encoding: "xml"}, "unknown encoding"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("New(%+v) error = %v, want it to contain %q", tc.cfg, err, tc.want)
			}
		})
	}
}

func TestValidateQoS(t *testing.T) {
	for _, q := range []byte{0, 1, 2} {
		if err := validateQoS(q); err != nil {
			t.Errorf("validateQoS(%d) = %v, want nil", q, err)
		}
	}
	for _, q := range []byte{3, 255} {
		if err := validateQoS(q); err == nil {
			t.Errorf("validateQoS(%d) = nil, want error", q)
		}
	}
}

func TestLoadQoS(t *testing.T) {
	cases := []struct {
		env  string
		want byte
		err  bool
	}{
		{"", DefaultQoS, false}, // unset → default
		{"0", 0, false},         // QoS 0 must round-trip (fire-and-forget)
		{"1", 1, false},
		{"2", 2, false},
		{"  2  ", 2, false}, // surrounding whitespace trimmed
		{"3", 0, true},      // out of range
		{"abc", 0, true},    // not numeric
		{"-1", 0, true},     // negative
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("env=%q", tc.env), func(t *testing.T) {
			t.Setenv("SINK_MQTT_QOS", tc.env)
			got, err := LoadQoS()
			if tc.err {
				if err == nil {
					t.Fatalf("LoadQoS() = %d, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadQoS() error = %v, want nil", err)
			}
			if got != tc.want {
				t.Errorf("LoadQoS() = %d, want %d", got, tc.want)
			}
		})
	}
}

// PublishTo publishes to the given topic instead of the configured default.
func TestPublishToOverridesTopic(t *testing.T) {
	fake := &fakePublisher{}
	p := testPublisher(fake, jsonEncoder, 1)

	if err := p.PublishTo(context.Background(), "bee/topic", sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("PublishTo: %v", err)
	}
	if got := fake.calls[0].topic; got != "bee/topic" {
		t.Errorf("published to topic %q, want %q", got, "bee/topic")
	}
}
