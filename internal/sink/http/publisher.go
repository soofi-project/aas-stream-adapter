// Package http implements mirror.Publisher for the IDTA HTTP REST push scenario
// (Discussion Paper 05/2025, Chapter 4.2.3) using only the net/http standard
// library.
//
// Unlike the broker sinks (Kafka, NATS, MQTT), the HTTP sink is an EVENTING
// transport, not a durable mirror: it POSTs each observed change to a configured
// subscriber endpoint fire-and-forget, with no checkpoint store and no resume.
// It is driven by internal/eventing.Run (not mirror.Run), so a Publish that
// ultimately fails is logged and dropped rather than halting the pipeline. This
// matches the broker-less push scenario the IDTA whitepaper describes: a live
// notification stream, not a replayable log. Callers that need durability use a
// broker sink.
//
// Within a single Publish, transient failures are retried: a network error or a
// 429/5xx response triggers an exponential backoff and another attempt, up to
// MaxAttempts. A non-429 4xx is treated as a permanent client error and is not
// retried. Only the PUSH variant is implemented (the adapter POSTs out); the
// pull/poll variant (the adapter impersonating a broker) is deliberately not
// built.
package http

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// SinkName is the prefix returned by Publisher.Name() (for logging/metrics).
const SinkName = "http"

// DefaultTimeout bounds a single POST (connect + write + read response). It is
// applied by LoadTimeout when SINK_HTTP_TIMEOUT is unset.
const DefaultTimeout = 10 * time.Second

// DefaultMaxAttempts is the total number of POST attempts (initial + retries)
// LoadMaxAttempts applies when SINK_HTTP_MAX_ATTEMPTS is unset.
const DefaultMaxAttempts = 4

// Backoff bounds between retry attempts: the delay doubles from
// defaultBackoffBase up to defaultBackoffMax.
const (
	defaultBackoffBase = 200 * time.Millisecond
	defaultBackoffMax  = 5 * time.Second
)

// Encoding selects the wire encoding of the published IDTA payload.
type Encoding string

const (
	// EncodingJSON serialises the IDTA payload as JSON. Default.
	// The Payload field is embedded as a native JSON object.
	EncodingJSON Encoding = "json"
	// EncodingJSONString serialises the Payload field as a JSON-escaped
	// string holding the marshalled JSON text (double-encoded, no base64).
	// Satisfies Part 1's OpenAPI-declared `payload: type: string`, but not
	// the metamodel-level BlobType primitive, which specifically mandates
	// base64.
	EncodingJSONString Encoding = "json+string"
	// EncodingJSONBase64 serialises the Payload field as a bare base64
	// string of the marshalled JSON bytes, with no object wrapper — the
	// literal wire form Part 1's metamodel specifies for EventPayload.payload
	// (typed BlobType, always base64 in JSON).
	EncodingJSONBase64 Encoding = "json+base64"
	// EncodingJSONBlob serialises the outer envelope as JSON but wraps the
	// Payload field as a Blob object (contentType=application/json,
	// base64-encoded JSON bytes as value), following the IDTA Discussion
	// Paper (05/2025) Blob mapping rule. For HTTP REST this is the reading
	// an implementer following the Discussion Paper's prose is likely to
	// reach, though it is not what EventPayload.payload is actually typed
	// as (BlobType, the primitive, not the `Blob` SubmodelElement class).
	EncodingJSONBlob Encoding = "json+blob"
)

// encoder serialises an IDTA payload to the request body bytes.
type encoder func(event.IDTAEventPayload) ([]byte, error)

// LoadTimeout reads SINK_HTTP_TIMEOUT (a Go duration, e.g. "10s") and returns
// the resolved per-request timeout, or DefaultTimeout when unset. An invalid or
// non-positive value yields an error so misconfiguration surfaces at startup.
//
// Like the MQTT sink's LoadQoS, the HTTP sink owns its transport tuning: these
// settings stay out of the generic config package and are not threaded through
// newPublisher as extra parameters.
func LoadTimeout() (time.Duration, error) {
	s := strings.TrimSpace(os.Getenv("SINK_HTTP_TIMEOUT"))
	if s == "" {
		return DefaultTimeout, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("http: invalid SINK_HTTP_TIMEOUT %q (want a positive Go duration like 10s)", s)
	}
	return d, nil
}

// LoadMaxAttempts reads SINK_HTTP_MAX_ATTEMPTS and returns the total number of
// POST attempts, or DefaultMaxAttempts when unset. A value below 1 is invalid.
func LoadMaxAttempts() (int, error) {
	s := strings.TrimSpace(os.Getenv("SINK_HTTP_MAX_ATTEMPTS"))
	if s == "" {
		return DefaultMaxAttempts, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("http: invalid SINK_HTTP_MAX_ATTEMPTS %q (want an integer >= 1)", s)
	}
	return n, nil
}

// Config configures the HTTP publisher.
type Config struct {
	// URL is the subscriber endpoint events are POSTed to. Required.
	URL string
	// Encoding selects the payload wire encoding. Defaults to EncodingJSON.
	Encoding Encoding
	// Timeout bounds a single POST. Defaults to DefaultTimeout when <= 0.
	Timeout time.Duration
	// MaxAttempts is the total number of POST attempts (initial + retries).
	// Defaults to DefaultMaxAttempts when <= 0.
	MaxAttempts int
	// Semantics supplies the change-type IRIs. When zero, the values are
	// loaded from the environment via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Publisher implements mirror.Publisher by POSTing events to an HTTP endpoint.
// Use New to construct one; Close releases idle connections.
type Publisher struct {
	client      *http.Client
	url         string
	enc         encoder
	maxAttempts int
	backoffBase time.Duration
	backoffMax  time.Duration
	sem         event.ChangeTypeSemantics
	log         *slog.Logger
}

// New validates cfg and returns a Publisher backed by an http.Client.
//
// The client connects lazily, so New performs no network I/O; an unreachable
// endpoint only surfaces on the first Publish.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" {
		return nil, errors.New("http: Config.URL is required")
	}
	enc, err := encoderFor(cfg.Encoding)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	sem := cfg.Semantics
	if sem == (event.ChangeTypeSemantics{}) {
		sem = event.LoadChangeTypeSemantics()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Publisher{
		client:      &http.Client{Timeout: timeout},
		url:         cfg.URL,
		enc:         enc,
		maxAttempts: maxAttempts,
		backoffBase: defaultBackoffBase,
		backoffMax:  defaultBackoffMax,
		sem:         sem,
		log:         logger,
	}, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return SinkName + ":" + p.url }

// Publish maps ev to the IDTA wire payload, encodes it, and POSTs it to the
// configured endpoint. A 2xx response is success. A network error or a 429/5xx
// response is retried with exponential backoff up to MaxAttempts; a non-429 4xx
// is a permanent error and is not retried. A non-nil error means the event was
// not accepted after all attempts — the eventing runner logs and drops it.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, commitID string) error {
	payload, err := event.ToIDTAPayload(ev, p.sem)
	if err != nil {
		return fmt.Errorf("http: map event: %w", err)
	}
	payload.CommitID = commitID
	body, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("http: encode payload: %w", err)
	}

	var lastErr error
	for attempt := 1; attempt <= p.maxAttempts; attempt++ {
		if attempt > 1 {
			if err := p.sleepBackoff(ctx, attempt); err != nil {
				return fmt.Errorf("http: publish to %q: %w", p.url, err)
			}
		}

		status, err := p.post(ctx, body)
		if err != nil {
			// A cancelled/expired context is terminal, not a transient failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("http: publish to %q: %w", p.url, ctxErr)
			}
			lastErr = err // network-level error → retry
			continue
		}

		switch {
		case status >= 200 && status < 300:
			return nil
		case status == http.StatusTooManyRequests || status >= 500:
			lastErr = fmt.Errorf("retryable status %d", status)
			continue
		default:
			return fmt.Errorf("http: publish to %q: non-retryable status %d", p.url, status)
		}
	}
	return fmt.Errorf("http: publish to %q: exhausted %d attempts: %w", p.url, p.maxAttempts, lastErr)
}

// post issues a single POST and returns the response status code. The response
// body is drained and closed so the underlying connection can be reused.
func (p *Publisher) post(ctx context.Context, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// sleepBackoff waits before retry attempt (>= 2), doubling the delay from
// backoffBase up to backoffMax, and returns ctx.Err() if the context is
// cancelled while waiting.
func (p *Publisher) sleepBackoff(ctx context.Context, attempt int) error {
	d := p.backoffBase << (attempt - 2)
	if d <= 0 || d > p.backoffMax { // <= 0 guards the shift overflowing
		d = p.backoffMax
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Close releases idle keep-alive connections.
func (p *Publisher) Close() error {
	p.client.CloseIdleConnections()
	return nil
}

// encoderFor selects the payload encoder for enc.
func encoderFor(enc Encoding) (encoder, error) {
	switch enc {
	case EncodingJSON, "":
		return jsonEncoder, nil
	case EncodingJSONString:
		return jsonStringEncoder, nil
	case EncodingJSONBase64:
		return jsonBase64Encoder, nil
	case EncodingJSONBlob:
		return jsonBlobEncoder, nil
	default:
		return nil, fmt.Errorf("http: unknown encoding %q", enc)
	}
}

// jsonEncoder serialises the IDTA payload as JSON with the Payload field
// embedded as a native JSON object.
func jsonEncoder(p event.IDTAEventPayload) ([]byte, error) {
	return json.Marshal(p)
}

// stringEnvelope is the json+string and json+base64 wire format: identical to
// IDTAEventPayload but with the Payload field replaced by a plain string
// (JSON text for jsonStringEncoder, base64 for jsonBase64Encoder). Kept local
// so IDTAEventPayload stays transport-neutral.
type stringEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     string         `json:"sourceSemanticId,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID string         `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            string         `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *string        `json:"payload,omitempty"`
}

func stringEnvelopeFrom(p event.IDTAEventPayload) stringEnvelope {
	return stringEnvelope{
		Source:               p.Source,
		SourceSemanticID:     p.SourceSemanticID,
		ObservableReference:  p.ObservableReference,
		ObservableSemanticID: p.ObservableSemanticID,
		Topic:                p.Topic,
		SubjectID:            p.SubjectID,
		CommitID:             p.CommitID,
		Timestamp:            p.Timestamp,
	}
}

// jsonStringEncoder serialises the outer envelope as JSON but wraps the
// Payload field as a JSON-escaped string (double-encoded JSON text, no
// base64). Satisfies EventPayload.payload's OpenAPI `type: string`, but not
// Part 1's BlobType primitive.
func jsonStringEncoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+string: %w", err)
		}
		s := string(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// jsonBase64Encoder serialises the outer envelope as JSON but wraps the
// Payload field as a bare base64 string of the marshalled JSON bytes, with no
// object wrapper — the literal wire form Part 1's metamodel specifies for
// EventPayload.payload (BlobType).
func jsonBase64Encoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+base64: %w", err)
		}
		s := base64.StdEncoding.EncodeToString(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// blobEnvelope is the json+blob wire format: identical to IDTAEventPayload but
// with the Payload field replaced by a Blob (contentType + base64 value).
// Kept local to the encoder so IDTAEventPayload stays transport-neutral.
type blobEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     string         `json:"sourceSemanticId,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID string         `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            string         `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *blobField     `json:"payload,omitempty"`
}

type blobField struct {
	ContentType string `json:"contentType"`
	Value       string `json:"value"`
}

// jsonBlobEncoder serialises the outer envelope as JSON but wraps the Payload
// field as a Blob: contentType=application/json, value=base64(JSON(payload)).
func jsonBlobEncoder(p event.IDTAEventPayload) ([]byte, error) {
	env := blobEnvelope{
		Source:               p.Source,
		SourceSemanticID:     p.SourceSemanticID,
		ObservableReference:  p.ObservableReference,
		ObservableSemanticID: p.ObservableSemanticID,
		Topic:                p.Topic,
		SubjectID:            p.SubjectID,
		CommitID:             p.CommitID,
		Timestamp:            p.Timestamp,
	}
	if p.Payload != nil {
		payloadBytes, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for blob: %w", err)
		}
		env.Payload = &blobField{
			ContentType: "application/json",
			Value:       base64.StdEncoding.EncodeToString(payloadBytes),
		}
	}
	return json.Marshal(env)
}

// Compile-time assertion.
var _ mirror.Publisher = (*Publisher)(nil)
