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

// maxEntityBody caps how much of a GET response body getCurrent reads for the
// no-op comparison. An entity larger than this fails the JSON parse of
// the truncated body and falls open to a normal write.
const maxEntityBody = 8 << 20

// DefaultSuppressNoop is the default for no-op apply suppression: before
// a create/update the applier GETs the current state and skips the write when
// it is semantically identical to the event payload, so a dual-adapter echo
// loop terminates after exactly one echo event per direction.
const DefaultSuppressNoop = true

// LoadSuppressNoop reads APPLY_BASYX_SUPPRESS_NOOP and returns whether no-op
// apply suppression is enabled, or DefaultSuppressNoop when unset. An invalid
// value yields an error so misconfiguration surfaces at startup.
func LoadSuppressNoop() (bool, error) {
	s := strings.TrimSpace(os.Getenv("APPLY_BASYX_SUPPRESS_NOOP"))
	if s == "" {
		return DefaultSuppressNoop, nil
	}
	v, err := strconv.ParseBool(s)
	if err != nil {
		return false, fmt.Errorf("basyx: invalid APPLY_BASYX_SUPPRESS_NOOP %q (want a boolean like true/false)", s)
	}
	return v, nil
}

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
	// DisableSuppressNoop turns off no-op apply suppression. The zero
	// value keeps suppression enabled (DefaultSuppressNoop); use
	// LoadSuppressNoop to derive this field from the environment.
	DisableSuppressNoop bool
	// Semantics supplies the change-type IRIs matched against incoming
	// changeType values. When zero, the values are loaded from the environment
	// via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Applier implements mirror.Publisher for the IN path: each received
// IngestedEvent is mapped to a BaSyx REST operation and applied to the target
// AAS environment. Use New to construct one; Close releases idle connections.
type Applier struct {
	client       *http.Client
	baseURL      string
	maxAttempts  int
	backoffBase  time.Duration
	backoffMax   time.Duration
	sem          event.ChangeTypeSemantics
	suppressNoop bool
	log          *slog.Logger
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
		client:       &http.Client{Timeout: timeout},
		baseURL:      strings.TrimRight(cfg.BaseURL, "/"),
		maxAttempts:  maxAttempts,
		backoffBase:  defaultBackoffBase,
		backoffMax:   defaultBackoffMax,
		sem:          sem,
		suppressNoop: !cfg.DisableSuppressNoop,
		log:          logger,
	}, nil
}

// Name implements mirror.Publisher.
func (a *Applier) Name() string { return ApplierName + ":" + a.baseURL }

// Publish implements mirror.Publisher: it maps ev (an *event.IngestedEvent
// from the broker IN consumers) to a BaSyx REST operation and applies it.
//
// The envelope's commit identifier is the one carried on the received
// payload; the inbound path cannot act on it (the AAS REST API offers no
// atomic batch), so the envelope is accepted for interface conformance and
// ignored.
//
// Unmappable events (ErrSkip from MapOperation) are logged and dropped rather
// than returned as errors: the IN path is at-least-once, and a poison event
// that can never be applied must not wedge the pipeline behind it. A non-nil
// error means the change was not applied and the caller must not advance the
// checkpoint.
func (a *Applier) Publish(ctx context.Context, ev event.Event, _ event.Envelope) error {
	ie, ok := ev.(*event.IngestedEvent)
	if !ok {
		return fmt.Errorf("basyx: cannot apply %T (want *event.IngestedEvent)", ev)
	}
	op, err := MapOperation(ie.Payload, a.sem)
	if err != nil {
		if errors.Is(err, ErrSkip) {
			a.log.Warn("basyx apply: skipping unmappable event",
				"reason", err,
				"changeType", ie.Payload.ChangeType,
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
//
// For ops carrying a ChangeKind (i.e. everything mapped from an IDTA event),
// Apply is idempotent under at-least-once replay:
//
//   - created + 409: the resource already exists (replay, or a POST whose
//     response was lost) — the create is reissued as a PUT upsert on the
//     resource path.
//   - deleted + 404: already deleted — success.
//   - created/updated + 404: the target is gone (a later delete was already
//     applied, or the create never arrived) — logged and dropped so the
//     checkpoint advances. No create-fallback: SME events carry only the
//     idShortPath, not the parent structure, and recreating would resurrect
//     deleted entities.
//
// Ops without a ChangeKind keep strict semantics.
func (a *Applier) Apply(ctx context.Context, op Operation) error {
	if a.shouldSuppress(ctx, op) {
		a.log.Debug("basyx apply: no-op write suppressed (echo)",
			"change", op.ChangeKind, "entity", op.EntityKind, "id", op.ID)
		return nil
	}

	err := a.attempt(ctx, op.Method, op.Path, op.Body)
	if err == nil || op.ChangeKind == "" {
		return err
	}

	switch {
	case op.ChangeKind == ChangeCreated && op.Method == http.MethodPost && errors.Is(err, ErrConflict):
		path, ok := resourcePath(op.EntityKind, op.ID)
		if !ok {
			return err
		}
		a.log.Info("basyx apply: create conflict, falling back to PUT upsert",
			"entity", op.EntityKind, "id", op.ID)
		return a.attempt(ctx, http.MethodPut, path, op.Body)
	case op.ChangeKind == ChangeDeleted && errors.Is(err, ErrNotFound):
		a.log.Debug("basyx apply: delete of absent resource, treating as success",
			"entity", op.EntityKind, "id", op.ID)
		return nil
	case errors.Is(err, ErrNotFound): // created (SME upsert PUT) or updated
		a.log.Warn("basyx apply: target gone, dropping event",
			"change", op.ChangeKind, "entity", op.EntityKind, "id", op.ID)
		return nil
	}
	return err
}

// shouldSuppress implements no-op apply suppression: for a create/update
// it GETs the current state of the target resource and reports true when that
// state is semantically identical to the event payload. Skipping the write
// produces no DB change, hence no change event, so the dual-adapter echo loop
// (CDC events carry no writer identity) terminates after exactly one echo
// event per direction.
//
// Fail open: any GET failure or comparison mismatch returns false and the
// write proceeds as usual — at worst a lost suppression costs one extra echo
// cycle, never a lost write. The GET is a single request without the retry
// loop: a transient failure just means "do not suppress".
func (a *Applier) shouldSuppress(ctx context.Context, op Operation) bool {
	if !a.suppressNoop || op.Body == nil {
		return false
	}
	if op.ChangeKind != ChangeCreated && op.ChangeKind != ChangeUpdated {
		return false
	}
	// PUT ops already address the resource; a POST create addresses the
	// collection, so the GET goes to the id-addressed resource path instead
	// (SubmodelElements never POST — their creates are upsert PUTs).
	path := op.Path
	if op.Method == http.MethodPost {
		var ok bool
		if path, ok = resourcePath(op.EntityKind, op.ID); !ok {
			return false
		}
	}
	current, ok := a.getCurrent(ctx, path)
	if !ok {
		return false
	}
	equal, err := equalEntity(op.EntityKind, current, op.Body)
	if err != nil {
		// Surface canonicalisation failures distinctly: a remote body the SDK
		// rejects means suppression silently never fires, which would be
		// indistinguishable from a genuine content mismatch at Debug level.
		a.log.Warn("basyx apply: cannot compare states, suppression inactive (fail open)",
			"reason", err, "entity", op.EntityKind, "id", op.ID)
		return false
	}
	return equal
}

// getCurrent issues a single GET (no retries) and returns the response body,
// capped at maxEntityBody. ok is false on any network error or non-2xx status
// (404 included).
func (a *Applier) getCurrent(ctx context.Context, path string) (body []byte, ok bool) {
	status, respBody, err := a.do(ctx, http.MethodGet, a.baseURL+path, nil, maxEntityBody)
	if err != nil || status < 200 || status >= 300 {
		return nil, false
	}
	return []byte(respBody), true
}

// resourcePath returns the id-addressed resource path for the PUT-upsert
// fallback of a conflicting create. SubmodelElements never take this route:
// their creates are already PUTs.
func resourcePath(entityKind, id string) (string, bool) {
	switch entityKind {
	case EntityShell:
		return ShellPath(id), true
	case EntitySubmodel:
		return SubmodelPath(id), true
	case EntityConceptDescription:
		return ConceptDescriptionPath(id), true
	}
	return "", false
}

// attempt runs one operation through the retry loop: transient failures
// (network errors, 429/5xx) back off and retry up to MaxAttempts, anything
// else is terminal.
func (a *Applier) attempt(ctx context.Context, method, path string, body []byte) error {
	url := a.baseURL + path

	var lastErr error
	for attempt := 1; attempt <= a.maxAttempts; attempt++ {
		if attempt > 1 {
			if err := a.sleepBackoff(ctx, attempt); err != nil {
				return fmt.Errorf("basyx: %s %s: %w", method, path, err)
			}
		}

		status, respBody, err := a.do(ctx, method, url, body, maxErrorBody)
		if err != nil {
			// Note: a retried POST is not idempotent — if the first attempt
			// succeeded but its response was lost, the retry yields a 409 for
			// an event that WAS applied. Apply resolves this via the
			// ErrConflict sentinel (409→PUT fallback).
			// A cancelled/expired context is terminal, not a transient failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return fmt.Errorf("basyx: %s %s: %w", method, path, ctxErr)
			}
			lastErr = err // network-level error → retry
			continue
		}

		switch {
		case status >= 200 && status < 300:
			return nil
		case status == http.StatusTooManyRequests || status >= 500:
			lastErr = &StatusError{Method: method, Path: path, Status: status, Body: respBody}
			continue
		default:
			return &StatusError{Method: method, Path: path, Status: status, Body: respBody}
		}
	}
	return fmt.Errorf("basyx: %s %s: exhausted %d attempts: %w", method, path, a.maxAttempts, lastErr)
}

// do issues a single request and returns the status code plus the response
// body, capped at maxBody bytes (< 0 reads the whole body). Any remainder is
// drained and closed so the underlying connection can be reused.
func (a *Applier) do(ctx context.Context, method, url string, body []byte, maxBody int64) (int, string, error) {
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
	var reader2 io.Reader = resp.Body
	if maxBody >= 0 {
		reader2 = io.LimitReader(resp.Body, maxBody)
	}
	head, readErr := io.ReadAll(reader2)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return 0, "", readErr
	}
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
