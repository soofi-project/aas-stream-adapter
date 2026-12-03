// Package http implements mirror.Publisher for the IDTA HTTP REST push scenario
// (Discussion Paper 05/2025, Chapter 4.2.3) using only the net/http standard
// library.
//
// It departs from that scenario twice. The Discussion Paper PUTs each event to
// the BasicEventElement's messageTopic, read as an endpoint URI; this sink
// POSTs every event to one fixed, deployment-configured URL and ignores
// messageTopic. A per-element endpoint would wire each publisher to its
// consumers one by one, which a broker exists to avoid.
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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/redact"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/wire"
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

// Encoding selects the wire encoding of the published IDTA payload. See
// package wire for the encoders themselves, shared across every sink.
type Encoding = wire.Encoding

const (
	EncodingJSON       = wire.EncodingJSON
	EncodingJSONString = wire.EncodingJSONString
	EncodingJSONBase64 = wire.EncodingJSONBase64
	EncodingJSONBlob   = wire.EncodingJSONBlob
)

// encoder serialises an IDTA payload to the request body bytes.
type encoder = wire.Encoder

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
	client *http.Client
	url    string
	// safeURL is url with its credentials redacted, for Name, errors and logs.
	safeURL     string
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
// endpoint only surfaces on the first Publish. The URL's syntax, however, is
// checked eagerly: a malformed URL is a permanent, non-retryable error, and
// checking it here rather than deferring to the first Publish avoids burning
// every event's full retry budget on a mistake that can never succeed.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" {
		return nil, errors.New("http: Config.URL is required")
	}
	if _, err := url.ParseRequestURI(cfg.URL); err != nil {
		// The parse error quotes the URL, credentials included, so only its
		// reason is wrapped.
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return nil, fmt.Errorf("http: invalid Config.URL %q: %w", redact.URL(cfg.URL), err)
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
		client: &http.Client{
			Timeout:       timeout,
			CheckRedirect: checkRedirect,
		},
		url:         cfg.URL,
		safeURL:     redact.URL(cfg.URL),
		enc:         enc,
		maxAttempts: maxAttempts,
		backoffBase: defaultBackoffBase,
		backoffMax:  defaultBackoffMax,
		sem:         sem,
		log:         logger,
	}, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return SinkName + ":" + p.safeURL }

// Publish maps ev to the IDTA wire payload, encodes it, and POSTs it to the
// configured endpoint. A 2xx response is success. A network error or a 429/5xx
// response is retried with exponential backoff, or after a longer Retry-After
// capped at the backoff maximum, up to MaxAttempts; a non-429 4xx and a
// 301/302/303 redirect are permanent errors and are not retried. A non-nil error
// means the event was not accepted after all attempts — the eventing runner
// logs and drops it.
//
// The payload's topic stays empty: the sink posts every event to one fixed,
// deployment-configured endpoint, so there is no topic it was delivered to.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	payload, err := event.ToIDTAPayload(ev, env, p.sem)
	if err != nil {
		return fmt.Errorf("http: map event: %w", err)
	}
	body, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("http: encode payload: %w", err)
	}

	var lastErr error
	var retryAfter time.Duration
	for attempt := 1; attempt <= p.maxAttempts; attempt++ {
		if attempt > 1 {
			if err := p.sleepBackoff(ctx, attempt, retryAfter); err != nil {
				return fmt.Errorf("http: publish to %q: %w", p.safeURL, err)
			}
		}

		status, hdr, err := p.post(ctx, body)
		retryAfter = 0
		if err != nil {
			// A cancelled/expired context is terminal, not a transient failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("http: publish to %q: %w", p.safeURL, ctxErr)
			}
			// net/http strips a password from the URL it quotes, but not a
			// user given without one (a token), so the error gets ours.
			var uerr *url.Error
			if errors.As(err, &uerr) {
				uerr.URL = p.safeURL
			}
			lastErr = err // network-level error → retry
			continue
		}

		switch {
		case status >= 200 && status < 300:
			return nil
		case status == http.StatusTooManyRequests || status >= 500:
			lastErr = fmt.Errorf("retryable status %d", status)
			retryAfter = parseRetryAfter(hdr.Get("Retry-After"), time.Now())
			continue
		case status == http.StatusRequestEntityTooLarge:
			return fmt.Errorf("http: publish to %q: status 413: %w", p.safeURL, &mirror.EventTooLargeError{
				Sink: SinkName, Size: len(body),
				Hint: "the subscriber endpoint's request body limit",
			})
		case status >= 300 && status < 400:
			return fmt.Errorf("http: publish to %q: redirect status %d to %q is not followed; configure the target URL", p.safeURL, status, redact.URL(hdr.Get("Location")))
		default:
			return fmt.Errorf("http: publish to %q: non-retryable status %d", p.safeURL, status)
		}
	}
	return fmt.Errorf("http: publish to %q: exhausted %d attempts: %w", p.safeURL, p.maxAttempts, lastErr)
}

// checkRedirect follows a 307 or 308, which keep method and body, up to Go's
// default of ten hops. It stops at a 301, 302 or 303: Go would follow those
// with a GET without body, and a 2xx to that GET would pass for delivery of an
// event the endpoint never received. The 3xx then fails the publish.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if req.Method != http.MethodPost {
		return http.ErrUseLastResponse
	}
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// post issues a single POST and returns the response status code and
// headers. The response body is drained and closed so the underlying
// connection can be reused.
func (p *Publisher) post(ctx context.Context, body []byte) (int, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header, nil
}

// parseRetryAfter reads a Retry-After value, either delay seconds or an HTTP
// date, and returns the delay it asks for, or 0 when it is absent or invalid.
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if n, err := strconv.Atoi(v); err == nil {
		if n <= 0 {
			return 0
		}
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

// sleepBackoff waits before retry attempt (>= 2), doubling the delay from
// backoffBase up to backoffMax, and returns ctx.Err() if the context is
// cancelled while waiting. A longer delay the endpoint asked for with
// Retry-After is honoured up to backoffMax, so one endpoint cannot stall the
// pipeline for longer than the sink's own backoff would.
func (p *Publisher) sleepBackoff(ctx context.Context, attempt int, retryAfter time.Duration) error {
	d := p.backoffBase << (attempt - 2)
	if d <= 0 || d > p.backoffMax { // <= 0 guards the shift overflowing
		d = p.backoffMax
	}
	if retryAfter > d {
		d = min(retryAfter, p.backoffMax)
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

// encoderFor selects the payload encoder for enc. See package wire for the
// encoders themselves, shared across every sink.
func encoderFor(enc Encoding) (encoder, error) { return wire.EncoderFor(enc) }

// jsonEncoder and its siblings alias the shared implementations in package
// wire; kept as package-level vars so existing call sites and tests in this
// package are unaffected by the dedup.
var (
	jsonEncoder       = wire.JSONEncoder
	jsonStringEncoder = wire.JSONStringEncoder
	jsonBase64Encoder = wire.JSONBase64Encoder
	jsonBlobEncoder   = wire.JSONBlobEncoder
)

// Compile-time assertion.
var _ mirror.Publisher = (*Publisher)(nil)
