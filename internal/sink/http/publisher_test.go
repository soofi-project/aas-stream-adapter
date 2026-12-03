package http

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

func testSem() event.ChangeTypeSemantics {
	return event.ChangeTypeSemantics{
		Created: event.IRIChangeTypeCreated,
		Updated: event.IRIChangeTypeUpdated,
		Deleted: event.IRIChangeTypeDeleted,
	}
}

// testPublisher builds a Publisher targeting url with near-zero backoff so retry
// tests do not incur real delays.
func testPublisher(t *testing.T, url string, enc Encoding, maxAttempts int) *Publisher {
	t.Helper()
	p, err := New(Config{URL: url, Encoding: enc, MaxAttempts: maxAttempts, Semantics: testSem()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p.backoffBase = time.Millisecond
	p.backoffMax = time.Millisecond
	return p
}

func sampleEvent() *event.AasEvent {
	return &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
}

// capturedRequest records what the receiver saw.
type capturedRequest struct {
	method      string
	contentType string
	body        []byte
}

func TestPublishPostsIDTAPayloadAsJSON(t *testing.T) {
	var got capturedRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.method = r.Method
		got.contentType = r.Header.Get("Content-Type")
		got.body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 1)
	defer p.Close()

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{CommitID: "16B374D848"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got.method != http.MethodPost {
		t.Errorf("method = %q, want POST", got.method)
	}
	if got.contentType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got.contentType)
	}
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(got.body, &payload); err != nil {
		t.Fatalf("posted body is not valid IDTA JSON: %v", err)
	}
	if payload.ChangeType != event.IRIChangeTypeCreated {
		t.Errorf("SourceSemanticID = %q, want created IRI", payload.SourceSemanticID)
	}
	if got := event.ObservableReferenceID(payload.ObservableReference); got != "urn:aas:1" {
		t.Errorf("ObservableReference = %s, want urn:aas:1", got)
	}
	if payload.CommitID != "16B374D848" {
		t.Errorf("CommitID = %q, want %q", payload.CommitID, "16B374D848")
	}
}

func TestPublishPostsIDTAPayloadAsJSONBlob(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSONBlob, 1)
	defer p.Close()

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("posted body is not valid JSON: %v", err)
	}
	payloadField, ok := raw["payload"]
	if !ok {
		t.Fatal("posted body has no \"payload\" field")
	}
	var blob struct {
		ContentType string `json:"contentType"`
		Value       string `json:"value"`
	}
	if err := json.Unmarshal(payloadField, &blob); err != nil {
		t.Fatalf("payload field is not a Blob object: %v", err)
	}
	if blob.ContentType != "application/json" {
		t.Errorf("payload.contentType = %q, want application/json", blob.ContentType)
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

func TestPublishRetriesOn5xxThenSucceeds(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable) // 503 on attempts 1 and 2
			return
		}
		w.WriteHeader(http.StatusOK) // succeed on attempt 3
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 4)
	defer p.Close()

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if n := atomic.LoadInt32(&calls); n != 3 {
		t.Errorf("server saw %d requests, want 3 (2 retries then success)", n)
	}
}

func TestPublishRetriesOn429(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) < 2 {
			w.WriteHeader(http.StatusTooManyRequests) // 429 on first attempt
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 3)
	defer p.Close()

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if n := atomic.LoadInt32(&calls); n != 2 {
		t.Errorf("server saw %d requests, want 2 (1 retry then success)", n)
	}
}

func TestPublishDoesNotRetryOn4xx(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadRequest) // 400 → permanent
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 4)
	defer p.Close()

	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if err == nil {
		t.Fatal("Publish returned nil, want a non-retryable error")
	}
	if !strings.Contains(err.Error(), "non-retryable status 400") {
		t.Errorf("error = %v, want it to mention non-retryable status 400", err)
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("server saw %d requests, want 1 (4xx must not be retried)", n)
	}
}

func TestPublishExhaustsRetries(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusServiceUnavailable) // always 503
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 3)
	defer p.Close()

	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if err == nil {
		t.Fatal("Publish returned nil, want an exhausted-attempts error")
	}
	if !strings.Contains(err.Error(), "exhausted 3 attempts") {
		t.Errorf("error = %v, want it to mention exhausted 3 attempts", err)
	}
	if n := atomic.LoadInt32(&calls); n != 3 {
		t.Errorf("server saw %d requests, want 3 (== MaxAttempts)", n)
	}
}

func TestPublishRetriesOnTransportError(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// First attempt: stall past the client timeout to force a transport-level
		// error (not an HTTP status). Later attempts respond immediately.
		if atomic.AddInt32(&calls, 1) == 1 {
			time.Sleep(150 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, err := New(Config{URL: srv.URL, Encoding: EncodingJSON, MaxAttempts: 3, Timeout: 40 * time.Millisecond, Semantics: testSem()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	p.backoffBase = time.Millisecond
	p.backoffMax = time.Millisecond

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if n := atomic.LoadInt32(&calls); n != 2 {
		t.Errorf("server saw %d requests, want 2 (transport error then success)", n)
	}
}

func TestPublishAbortsBackoffOnContextCancel(t *testing.T) {
	var calls int32
	ctx, cancel := context.WithCancel(context.Background())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		cancel() // cancel while handling attempt 1; the retry backoff must observe it
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	p, err := New(Config{URL: srv.URL, Encoding: EncodingJSON, MaxAttempts: 5, Semantics: testSem()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	// Long backoff so the only way out of the sleep is ctx cancellation.
	p.backoffBase = time.Hour
	p.backoffMax = time.Hour

	err = p.Publish(ctx, sampleEvent(), event.Envelope{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish error = %v, want it to wrap context.Canceled", err)
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("server saw %d requests, want 1 (cancelled during first backoff)", n)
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

func TestPublishJSONBlobOmitsPayloadForDeletes(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSONBlob, 1)
	defer p.Close()

	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("posted body is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events in json+blob mode")
	}
}

func TestPublishHonorsContextCancellation(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 4)
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled → Publish must abort without contacting the server

	err := p.Publish(ctx, sampleEvent(), event.Envelope{})
	if err == nil {
		t.Fatal("Publish returned nil, want a context-cancelled error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want it to wrap context.Canceled", err)
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Errorf("server saw %d requests, want 0 (cancelled before any POST)", n)
	}
}

func TestPublishJSONOmitsPayloadForDeletes(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 1)
	defer p.Close()

	deleteEvent := &event.AasEvent{
		Type:      event.AasDeleted,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:1", nil),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	if err := p.Publish(context.Background(), deleteEvent, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("posted body is not valid JSON: %v", err)
	}
	if _, ok := raw["payload"]; ok {
		t.Error("payload field must be absent for delete events")
	}
}

func TestNameIncludesURL(t *testing.T) {
	p := testPublisher(t, "http://example.test/hook", EncodingJSON, 1)
	if got := p.Name(); !strings.Contains(got, "http://example.test/hook") {
		t.Errorf("Name() = %q, want it to include the target URL", got)
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"missing URL", Config{Encoding: EncodingJSON}, "Config.URL is required"},
		{"unknown encoding", Config{URL: "http://x", Encoding: "xml"}, "unknown encoding"},
		// A malformed URL is a permanent error: rejecting it in New rather than
		// deferring to the first Publish avoids burning every event's full
		// retry budget on a mistake that can never succeed.
		{"malformed URL", Config{URL: "http://[::1", Encoding: EncodingJSON}, "invalid Config.URL"},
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

func TestNewAppliesDefaults(t *testing.T) {
	p, err := New(Config{URL: "http://x", Semantics: testSem()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if p.maxAttempts != DefaultMaxAttempts {
		t.Errorf("maxAttempts = %d, want default %d", p.maxAttempts, DefaultMaxAttempts)
	}
	if p.client.Timeout != DefaultTimeout {
		t.Errorf("client.Timeout = %v, want default %v", p.client.Timeout, DefaultTimeout)
	}
}

func TestLoadTimeout(t *testing.T) {
	cases := []struct {
		env  string
		want time.Duration
		err  bool
	}{
		{"", DefaultTimeout, false},
		{"5s", 5 * time.Second, false},
		{"  250ms  ", 250 * time.Millisecond, false},
		{"0s", 0, true},
		{"-1s", 0, true},
		{"nope", 0, true},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("env=%q", tc.env), func(t *testing.T) {
			t.Setenv("SINK_HTTP_TIMEOUT", tc.env)
			got, err := LoadTimeout()
			if tc.err {
				if err == nil {
					t.Fatalf("LoadTimeout() = %v, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadTimeout() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("LoadTimeout() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLoadMaxAttempts(t *testing.T) {
	cases := []struct {
		env  string
		want int
		err  bool
	}{
		{"", DefaultMaxAttempts, false},
		{"1", 1, false},
		{"  7 ", 7, false},
		{"0", 0, true},
		{"-3", 0, true},
		{"abc", 0, true},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("env=%q", tc.env), func(t *testing.T) {
			t.Setenv("SINK_HTTP_MAX_ATTEMPTS", tc.env)
			got, err := LoadMaxAttempts()
			if tc.err {
				if err == nil {
					t.Fatalf("LoadMaxAttempts() = %v, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadMaxAttempts() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("LoadMaxAttempts() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestPublishMaps413ToEventTooLarge(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 4)
	defer p.Close()

	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if !errors.Is(err, mirror.ErrEventTooLarge) {
		t.Fatalf("Publish error = %v, want ErrEventTooLarge", err)
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("server saw %d requests, want 1 (413 must not be retried)", n)
	}
}

// A 301/302/303 is not followed: Go would follow it with a GET without body,
// and a 2xx to that GET would report an event as delivered that the endpoint
// never received. A 307/308 keeps method and body and is followed.
func TestPublishRedirects(t *testing.T) {
	for _, c := range []struct {
		code    int
		follows bool
	}{{301, false}, {302, false}, {303, false}, {307, true}, {308, true}} {
		t.Run(fmt.Sprint(c.code), func(t *testing.T) {
			var targetCalls, calls int32
			var targetMethod string
			var targetBody int
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&targetCalls, 1)
				b, _ := io.ReadAll(r.Body)
				targetMethod, targetBody = r.Method, len(b)
				w.WriteHeader(http.StatusOK)
			}))
			defer target.Close()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&calls, 1)
				http.Redirect(w, r, target.URL+"/events", c.code)
			}))
			defer srv.Close()

			p := testPublisher(t, srv.URL, EncodingJSON, 4)
			defer p.Close()

			err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
			if c.follows {
				if err != nil {
					t.Fatalf("Publish: %v", err)
				}
				if targetMethod != http.MethodPost || targetBody == 0 {
					t.Errorf("target saw %s with %d bytes, want POST with the event", targetMethod, targetBody)
				}
				return
			}
			if err == nil {
				t.Fatal("Publish returned nil, want an error for the redirect")
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("redirect status %d", c.code)) || !strings.Contains(err.Error(), target.URL+"/events") {
				t.Errorf("error = %v, want it to name status %d and the Location", err, c.code)
			}
			if n := atomic.LoadInt32(&targetCalls); n != 0 {
				t.Errorf("redirect target saw %d requests, want 0", n)
			}
			if n := atomic.LoadInt32(&calls); n != 1 {
				t.Errorf("endpoint saw %d requests, want 1 (a redirect is not retried)", n)
			}
		})
	}
}

// Credentials in the endpoint URL are sent as Basic auth but never appear in
// the sink's name or its errors, which the adapter logs at startup and on
// every dropped event.
func TestCredentialsStayOutOfNameAndErrors(t *testing.T) {
	var gotUser, gotPass string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPass, _ = r.BasicAuth()
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	withCreds := strings.Replace(srv.URL, "http://", "http://alice:s3cret@", 1)

	p := testPublisher(t, withCreds, EncodingJSON, 1)
	defer p.Close()
	if strings.Contains(p.Name(), "s3cret") {
		t.Errorf("Name() = %q leaks the password", p.Name())
	}
	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("Publish error = %v, want an error without the password", err)
	}
	if gotUser != "alice" || gotPass != "s3cret" {
		t.Errorf("endpoint saw Basic auth %q/%q, want alice/s3cret", gotUser, gotPass)
	}

	_, err = New(Config{URL: "http://alice:s3cret@exa mple.com/", Semantics: testSem()})
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("New error = %v, want an error without the password", err)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		in   string
		want time.Duration
	}{
		{"", 0},
		{"3", 3 * time.Second},
		{"0", 0},
		{"-1", 0},
		{"soon", 0},
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second},
		{now.Add(-time.Minute).Format(http.TimeFormat), 0},
	} {
		if got := parseRetryAfter(c.in, now); got != c.want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// A Retry-After longer than the sink's own backoff is honoured, but only up to
// the backoff maximum, so an endpoint cannot hold the pipeline for longer.
func TestPublishHonoursRetryAfterUpToMaxBackoff(t *testing.T) {
	var calls int32
	var first, second time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			first = time.Now()
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			second = time.Now()
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	p := testPublisher(t, srv.URL, EncodingJSON, 2)
	defer p.Close()
	p.backoffBase = time.Millisecond
	p.backoffMax = 300 * time.Millisecond

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if d := second.Sub(first); d < 250*time.Millisecond || d > 2*time.Second {
		t.Errorf("waited %v between attempts, want about the 300ms cap (not 1ms backoff, not 1h)", d)
	}
}

// net/http strips a password from the URL in its transport errors, but not a
// user given without one, which is a token; the sink's error must not carry
// it either.
func TestTokenStaysOutOfTransportErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close() // nothing listens any more: every attempt is a dial error

	p := testPublisher(t, "http://s3cr3ttoken@"+addr+"/hook", EncodingJSON, 2)
	defer p.Close()
	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if err == nil || strings.Contains(err.Error(), "s3cr3ttoken") {
		t.Errorf("Publish error = %v, want a dial error without the token", err)
	}
}

// A Location carrying credentials is redacted in the redirect error.
func TestRedirectLocationIsRedacted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://svc:pw-s3cret@new-host/hook")
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()
	p := testPublisher(t, srv.URL, EncodingJSON, 1)
	defer p.Close()
	err := p.Publish(context.Background(), sampleEvent(), event.Envelope{})
	if err == nil || strings.Contains(err.Error(), "pw-s3cret") {
		t.Errorf("Publish error = %v, want an error without the password", err)
	}
}
