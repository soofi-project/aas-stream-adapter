package basyx

import (
	"bytes"
	"context"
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

// ApplierName is the prefix returned by Applier.Name() (for logging/metrics).
const ApplierName = "apply-basyx"

// DefaultTimeout bounds a single request (connect + write + read response).
// It is applied by LoadTimeout when APPLY_BASYX_TIMEOUT is unset.
const DefaultTimeout = 10 * time.Second

// DefaultMaxAttempts is the total number of request attempts (initial +
// retries) LoadMaxAttempts applies when APPLY_BASYX_MAX_ATTEMPTS is unset.
const DefaultMaxAttempts = 4

// Backoff bounds between retry attempts: the delay doubles from
// defaultBackoffBase up to defaultBackoffMax.
const (
	defaultBackoffBase = 200 * time.Millisecond
	defaultBackoffMax  = 5 * time.Second
)

// maxErrorBody caps how much of an error response body is retained on a
// StatusError.
const maxErrorBody = 2048

// LoadTimeout reads APPLY_BASYX_TIMEOUT (a Go duration, e.g. "10s") and
// returns the resolved per-request timeout, or DefaultTimeout when unset. An
// invalid or non-positive value yields an error so misconfiguration surfaces
// at startup.
//
// Like the sinks, the apply client owns its transport tuning: these settings
// stay out of the generic config package.
func LoadTimeout() (time.Duration, error) {
	s := strings.TrimSpace(os.Getenv("APPLY_BASYX_TIMEOUT"))
	if s == "" {
		return DefaultTimeout, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("basyx: invalid APPLY_BASYX_TIMEOUT %q (want a positive Go duration like 10s)", s)
	}
	return d, nil
}

// LoadMaxAttempts reads APPLY_BASYX_MAX_ATTEMPTS and returns the total number
// of request attempts, or DefaultMaxAttempts when unset. A value below 1 is
// invalid.
func LoadMaxAttempts() (int, error) {
	s := strings.TrimSpace(os.Getenv("APPLY_BASYX_MAX_ATTEMPTS"))
	if s == "" {
		return DefaultMaxAttempts, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("basyx: invalid APPLY_BASYX_MAX_ATTEMPTS %q (want an integer >= 1)", s)
	}
	return n, nil
}

// Config configures the Applier.
type Config struct {
	// BaseURL is the root of the BaSyx AAS environment API (the server that
	// serves /shells, /submodels, /concept-descriptions). Required.
	BaseURL string
	// Timeout bounds a single request. Defaults to DefaultTimeout when <= 0.
	Timeout time.Duration
	// MaxAttempts is the total number of request attempts (initial + retries).
	// Defaults to DefaultMaxAttempts when <= 0.
	MaxAttempts int
	// Semantics supplies the change-type IRIs matched against incoming
	// SourceSemanticIDs. When zero, the values are loaded from the environment
	// via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Applier implements mirror.Publisher for the IN path: each received
// IngestedEvent is mapped to a BaSyx REST operation and applied to the target
// AAS environment. Use New to construct one; Close releases idle connections.
type Applier struct {
	client      *http.Client
	baseURL     string
	maxAttempts int
	backoffBase time.Duration
	backoffMax  time.Duration
	sem         event.ChangeTypeSemantics
	log         *slog.Logger
}

// New validates cfg and returns an Applier backed by an http.Client.
//
// The client connects lazily, so New performs no network I/O; an unreachable
// BaSyx environment only surfaces on the first Publish.
func New(cfg Config) (*Applier, error) {
	if cfg.BaseURL == "" {
		return nil, errors.New("basyx: Config.BaseURL is required")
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

	return &Applier{
		client:      &http.Client{Timeout: timeout},
		baseURL:     strings.TrimRight(cfg.BaseURL, "/"),
		maxAttempts: maxAttempts,
		backoffBase: defaultBackoffBase,
		backoffMax:  defaultBackoffMax,
		sem:         sem,
		log:         logger,
	}, nil
}

// Name implements mirror.Publisher.
func (a *Applier) Name() string { return ApplierName + ":" + a.baseURL }

// Publish implements mirror.Publisher: it maps ev (an *event.IngestedEvent
// from the broker IN consumers) to a BaSyx REST operation and applies it.
//
// Unmappable events (ErrSkip from MapOperation) are logged and dropped rather
// than returned as errors: the IN path is at-least-once, and a poison event
// that can never be applied must not wedge the pipeline behind it. A non-nil
// error means the change was not applied and the caller must not advance the
// checkpoint.
func (a *Applier) Publish(ctx context.Context, ev event.Event) error {
	ie, ok := ev.(*event.IngestedEvent)
	if !ok {
		return fmt.Errorf("basyx: cannot apply %T (want *event.IngestedEvent)", ev)
	}
	op, err := MapOperation(ie.Payload, a.sem)
	if err != nil {
		if errors.Is(err, ErrSkip) {
			a.log.Warn("basyx apply: skipping unmappable event",
				"reason", err,
				"sourceSemanticId", ie.Payload.SourceSemanticID,
				"observable", event.ObservableReferenceID(ie.Payload.ObservableReference))
			return nil
		}
		return err
	}
	return a.Apply(ctx, op)
}

// Apply issues op against the BaSyx environment. A 2xx response is success. A
// network error or a 429/5xx response is retried with exponential backoff up
// to MaxAttempts; any other non-2xx status is a permanent *StatusError (409
// and 404 match ErrConflict/ErrNotFound via errors.Is).
func (a *Applier) Apply(ctx context.Context, op Operation) error {
	url := a.baseURL + op.Path

	var lastErr error
	for attempt := 1; attempt <= a.maxAttempts; attempt++ {
		if attempt > 1 {
			if err := a.sleepBackoff(ctx, attempt); err != nil {
				return fmt.Errorf("basyx: %s %s: %w", op.Method, op.Path, err)
			}
		}

		status, body, err := a.do(ctx, op.Method, url, op.Body)
		if err != nil {
			// Note: a retried POST is not idempotent — if the first attempt
			// succeeded but its response was lost, the retry yields a 409 for
			// an event that WAS applied. #81 (idempotent apply) resolves this
			// via the ErrConflict sentinel (409→PUT fallback).
			// A cancelled/expired context is terminal, not a transient failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("basyx: %s %s: %w", op.Method, op.Path, ctxErr)
			}
			lastErr = err // network-level error → retry
			continue
		}

		switch {
		case status >= 200 && status < 300:
			return nil
		case status == http.StatusTooManyRequests || status >= 500:
			lastErr = &StatusError{Method: op.Method, Path: op.Path, Status: status, Body: body}
			continue
		default:
			return &StatusError{Method: op.Method, Path: op.Path, Status: status, Body: body}
		}
	}
	return fmt.Errorf("basyx: %s %s: exhausted %d attempts: %w", op.Method, op.Path, a.maxAttempts, lastErr)
}

// do issues a single request and returns the status code plus the beginning of
// the response body (capped at maxErrorBody). The remainder of the body is
// drained and closed so the underlying connection can be reused.
func (a *Applier) do(ctx context.Context, method, url string, body []byte) (int, string, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, "", err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := a.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	head, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, string(head), nil
}

// sleepBackoff waits before retry attempt (>= 2), doubling the delay from
// backoffBase up to backoffMax, and returns ctx.Err() if the context is
// cancelled while waiting.
func (a *Applier) sleepBackoff(ctx context.Context, attempt int) error {
	d := a.backoffBase << (attempt - 2)
	if d <= 0 || d > a.backoffMax { // <= 0 guards the shift overflowing
		d = a.backoffMax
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
func (a *Applier) Close() error {
	a.client.CloseIdleConnections()
	return nil
}

// Compile-time assertion.
var _ mirror.Publisher = (*Applier)(nil)
