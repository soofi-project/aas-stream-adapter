package basyx

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

type recordedRequest struct {
	Method string
	Path   string
	Body   string
}

// newApplier returns an Applier pointed at a httptest server whose handler
// records each request and replies with the next status from statuses (the
// last status repeats). Backoffs are shortened so retry tests stay fast.
// No-op suppression is disabled so the status sequence maps 1:1 onto write
// attempts; suppression behaviour is covered by newSuppressApplier tests.
func newApplier(t *testing.T, statuses []int, reqs *[]recordedRequest) (*Applier, *httptest.Server) {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		*reqs = append(*reqs, recordedRequest{Method: r.Method, Path: r.URL.EscapedPath(), Body: string(body)})
		i := int(n.Add(1)) - 1
		if i >= len(statuses) {
			i = len(statuses) - 1
		}
		w.WriteHeader(statuses[i])
	}))
	t.Cleanup(srv.Close)

	a, err := New(Config{
		BaseURL:             srv.URL,
		Semantics:           testSem,
		DisableSuppressNoop: true,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.backoffBase = time.Millisecond
	a.backoffMax = 5 * time.Millisecond
	return a, srv
}

func TestApply_MethodPathBody(t *testing.T) {
	tests := []struct {
		name string
		op   Operation
	}{
		{"post create", Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{"id":"x"}`)}},
		{"put update", Operation{Method: http.MethodPut, Path: ShellPath("urn:aas:1"), Body: []byte(`{"id":"x"}`)}},
		{"delete", Operation{Method: http.MethodDelete, Path: SubmodelPath("urn:sm:1")}},
		{"sme path with brackets", Operation{Method: http.MethodPut, Path: SubmodelElementPath("urn:sm:1", "sensors[0].temp"), Body: []byte(`{}`)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reqs []recordedRequest
			a, _ := newApplier(t, []int{http.StatusOK}, &reqs)
			if err := a.Apply(context.Background(), tt.op); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(reqs) != 1 {
				t.Fatalf("got %d requests, want 1", len(reqs))
			}
			if reqs[0].Method != tt.op.Method {
				t.Errorf("method = %s, want %s", reqs[0].Method, tt.op.Method)
			}
			if reqs[0].Body != string(tt.op.Body) {
				t.Errorf("body = %q, want %q", reqs[0].Body, tt.op.Body)
			}
		})
	}
}

func TestApply_RetriesThenSuccess(t *testing.T) {
	for _, transient := range []int{http.StatusInternalServerError, http.StatusTooManyRequests} {
		var reqs []recordedRequest
		a, _ := newApplier(t, []int{transient, transient, http.StatusOK}, &reqs)
		err := a.Apply(context.Background(), Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("status %d then success: Apply: %v", transient, err)
		}
		if len(reqs) != 3 {
			t.Fatalf("got %d requests, want 3", len(reqs))
		}
	}
}

func TestApply_ExhaustsAttempts(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusServiceUnavailable}, &reqs)
	err := a.Apply(context.Background(), Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Apply: want error after exhausting attempts")
	}
	if len(reqs) != DefaultMaxAttempts {
		t.Fatalf("got %d requests, want %d", len(reqs), DefaultMaxAttempts)
	}
}

func TestApply_PermanentClientError(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusBadRequest}, &reqs)
	err := a.Apply(context.Background(), Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{}`)})
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("err = %v, want *StatusError with 400", err)
	}
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1 (no retry on 4xx)", len(reqs))
	}
}

func TestApply_Sentinels(t *testing.T) {
	tests := []struct {
		status int
		want   error
	}{
		{http.StatusConflict, ErrConflict},
		{http.StatusNotFound, ErrNotFound},
	}
	for _, tt := range tests {
		var reqs []recordedRequest
		a, _ := newApplier(t, []int{tt.status}, &reqs)
		err := a.Apply(context.Background(), Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{}`)})
		if !errors.Is(err, tt.want) {
			t.Errorf("status %d: err = %v, want errors.Is %v", tt.status, err, tt.want)
		}
		if errors.Is(err, ErrSkip) {
			t.Errorf("status %d must not match ErrSkip", tt.status)
		}
	}
}

func TestApply_CreateConflictFallsBackToPut(t *testing.T) {
	tests := []struct {
		entity  string
		wantPut string
	}{
		{EntityShell, ShellPath("urn:x:1")},
		{EntitySubmodel, SubmodelPath("urn:x:1")},
		{EntityConceptDescription, ConceptDescriptionPath("urn:x:1")},
	}
	for _, tt := range tests {
		t.Run(tt.entity, func(t *testing.T) {
			var reqs []recordedRequest
			a, _ := newApplier(t, []int{http.StatusConflict, http.StatusNoContent}, &reqs)
			op := Operation{
				Method: http.MethodPost, Path: "/whatever", Body: []byte(`{"id":"urn:x:1"}`),
				ChangeKind: ChangeCreated, EntityKind: tt.entity, ID: "urn:x:1",
			}
			if err := a.Apply(context.Background(), op); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(reqs) != 2 {
				t.Fatalf("got %d requests, want 2 (POST then PUT)", len(reqs))
			}
			if reqs[1].Method != http.MethodPut || reqs[1].Path != tt.wantPut {
				t.Errorf("fallback = %s %s, want PUT %s", reqs[1].Method, reqs[1].Path, tt.wantPut)
			}
			if reqs[1].Body != string(op.Body) {
				t.Errorf("fallback body = %q, want %q", reqs[1].Body, op.Body)
			}
		})
	}
}

func TestApply_CreateConflictFallbackFailurePropagates(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusConflict, http.StatusBadRequest}, &reqs)
	op := Operation{
		Method: http.MethodPost, Path: ShellsCollection, Body: []byte(`{"id":"urn:x:1"}`),
		ChangeKind: ChangeCreated, EntityKind: EntityShell, ID: "urn:x:1",
	}
	err := a.Apply(context.Background(), op)
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("err = %v, want *StatusError with 400 from the PUT fallback", err)
	}
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
}

func TestApply_DeleteNotFoundIsSuccess(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusNotFound}, &reqs)
	op := Operation{
		Method: http.MethodDelete, Path: SubmodelPath("urn:sm:1"),
		ChangeKind: ChangeDeleted, EntityKind: EntitySubmodel, ID: "urn:sm:1",
	}
	if err := a.Apply(context.Background(), op); err != nil {
		t.Fatalf("Apply: replayed delete must be nil, got %v", err)
	}
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
}

func TestApply_UpdateNotFoundIsDropped(t *testing.T) {
	tests := []struct {
		name string
		op   Operation
	}{
		{"entity update after delete", Operation{
			Method: http.MethodPut, Path: ShellPath("urn:x:1"), Body: []byte(`{}`),
			ChangeKind: ChangeUpdated, EntityKind: EntityShell, ID: "urn:x:1",
		}},
		{"sme upsert with missing parent", Operation{
			Method: http.MethodPut, Path: SubmodelElementPath("urn:sm:1", "temp"), Body: []byte(`{}`),
			ChangeKind: ChangeCreated, EntityKind: EntitySubmodelElement, ID: "urn:sm:1/temp",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reqs []recordedRequest
			a, _ := newApplier(t, []int{http.StatusNotFound}, &reqs)
			if err := a.Apply(context.Background(), tt.op); err != nil {
				t.Fatalf("Apply: 404 on %s must be dropped (nil), got %v", tt.op.ChangeKind, err)
			}
			if len(reqs) != 1 {
				t.Fatalf("got %d requests, want 1", len(reqs))
			}
		})
	}
}

func TestApply_ContextCancelDuringBackoff(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusInternalServerError}, &reqs)
	a.backoffBase = time.Hour // force the cancel to hit during backoff
	a.backoffMax = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- a.Apply(ctx, Operation{Method: http.MethodPost, Path: "/shells", Body: []byte(`{}`)})
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Apply did not return after cancel")
	}
	if len(reqs) != 1 {
		t.Fatalf("got %d requests, want 1", len(reqs))
	}
}

func TestPublish_MapsIngestedEvent(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusCreated}, &reqs)
	ev := &event.IngestedEvent{Payload: payload(testSem.Created, ref("Submodel", "urn:sm:1"), map[string]any{"idShort": "x"})}
	if err := a.Publish(context.Background(), ev, event.Envelope{}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/submodels" {
		t.Fatalf("got %+v, want one POST /submodels", reqs)
	}
	if reqs[0].Body != `{"idShort":"x"}` {
		t.Fatalf("body = %q", reqs[0].Body)
	}
}

func TestPublish_SkipDoesNoRequest(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusOK}, &reqs)
	ev := &event.IngestedEvent{Payload: payload("urn:unknown:change", ref("Submodel", "urn:sm:1"), map[string]any{"x": 1})}
	if err := a.Publish(context.Background(), ev, event.Envelope{}); err != nil {
		t.Fatalf("Publish: skip must return nil, got %v", err)
	}
	if len(reqs) != 0 {
		t.Fatalf("got %d requests, want 0", len(reqs))
	}
}

func TestPublish_RejectsForeignEventType(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusOK}, &reqs)
	if err := a.Publish(context.Background(), nil, event.Envelope{}); err == nil {
		t.Fatal("Publish(nil event): want error")
	}
	if len(reqs) != 0 {
		t.Fatalf("got %d requests, want 0", len(reqs))
	}
}

func TestLoadTimeout(t *testing.T) {
	t.Setenv("APPLY_BASYX_TIMEOUT", "")
	if d, err := LoadTimeout(); err != nil || d != DefaultTimeout {
		t.Fatalf("unset: got %v, %v", d, err)
	}
	t.Setenv("APPLY_BASYX_TIMEOUT", "3s")
	if d, err := LoadTimeout(); err != nil || d != 3*time.Second {
		t.Fatalf("3s: got %v, %v", d, err)
	}
	for _, bad := range []string{"nope", "-1s", "0"} {
		t.Setenv("APPLY_BASYX_TIMEOUT", bad)
		if _, err := LoadTimeout(); err == nil {
			t.Fatalf("%q: want error", bad)
		}
	}
}

func TestLoadMaxAttempts(t *testing.T) {
	t.Setenv("APPLY_BASYX_MAX_ATTEMPTS", "")
	if n, err := LoadMaxAttempts(); err != nil || n != DefaultMaxAttempts {
		t.Fatalf("unset: got %v, %v", n, err)
	}
	t.Setenv("APPLY_BASYX_MAX_ATTEMPTS", "7")
	if n, err := LoadMaxAttempts(); err != nil || n != 7 {
		t.Fatalf("7: got %v, %v", n, err)
	}
	for _, bad := range []string{"zero", "0", "-2"} {
		t.Setenv("APPLY_BASYX_MAX_ATTEMPTS", bad)
		if _, err := LoadMaxAttempts(); err == nil {
			t.Fatalf("%q: want error", bad)
		}
	}
}

// newSuppressApplier returns an Applier with no-op suppression enabled,
// pointed at a server that answers GETs with getStatus/getBody and records
// write requests (anything but GET), answering them with 200.
func newSuppressApplier(t *testing.T, getStatus int, getBody string, writes *[]recordedRequest, gets *[]string) *Applier {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			*gets = append(*gets, r.URL.EscapedPath())
			w.WriteHeader(getStatus)
			_, _ = io.WriteString(w, getBody)
			return
		}
		body, _ := io.ReadAll(r.Body)
		*writes = append(*writes, recordedRequest{Method: r.Method, Path: r.URL.EscapedPath(), Body: string(body)})
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	a, err := New(Config{
		BaseURL:   srv.URL,
		Semantics: testSem,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a.backoffBase = time.Millisecond
	a.backoffMax = 5 * time.Millisecond
	return a
}

const suppressShellCanonical = `{"id":"urn:x:1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"},"idShort":"S"}`

// Same shell, different key order — as an aas4j-style server would return it.
const suppressShellReordered = `{"idShort":"S","assetInformation":{"assetKind":"Instance"},"id":"urn:x:1","modelType":"AssetAdministrationShell"}`

func TestApply_SuppressesNoopWrite(t *testing.T) {
	tests := []struct {
		name    string
		op      Operation
		wantGet string
	}{
		{"put update", Operation{
			Method: http.MethodPut, Path: ShellPath("urn:x:1"), Body: []byte(suppressShellCanonical),
			ChangeKind: ChangeUpdated, EntityKind: EntityShell, ID: "urn:x:1",
		}, ShellPath("urn:x:1")},
		{"post create resolves resource path", Operation{
			Method: http.MethodPost, Path: ShellsCollection, Body: []byte(suppressShellCanonical),
			ChangeKind: ChangeCreated, EntityKind: EntityShell, ID: "urn:x:1",
		}, ShellPath("urn:x:1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var writes []recordedRequest
			var gets []string
			a := newSuppressApplier(t, http.StatusOK, suppressShellReordered, &writes, &gets)
			if err := a.Apply(context.Background(), tt.op); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(writes) != 0 {
				t.Fatalf("got %d write requests, want 0 (suppressed): %+v", len(writes), writes)
			}
			if len(gets) != 1 || gets[0] != tt.wantGet {
				t.Fatalf("gets = %v, want one GET %s", gets, tt.wantGet)
			}
		})
	}
}

func TestApply_DifferentStateIsWritten(t *testing.T) {
	remote := `{"id":"urn:x:1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"},"idShort":"Renamed"}`
	var writes []recordedRequest
	var gets []string
	a := newSuppressApplier(t, http.StatusOK, remote, &writes, &gets)
	op := Operation{
		Method: http.MethodPut, Path: ShellPath("urn:x:1"), Body: []byte(suppressShellCanonical),
		ChangeKind: ChangeUpdated, EntityKind: EntityShell, ID: "urn:x:1",
	}
	if err := a.Apply(context.Background(), op); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(writes) != 1 || writes[0].Method != http.MethodPut {
		t.Fatalf("writes = %+v, want one PUT", writes)
	}
}

func TestApply_SuppressFailsOpen(t *testing.T) {
	tests := []struct {
		name      string
		getStatus int
		getBody   string
	}{
		{"get 404 (create path)", http.StatusNotFound, ""},
		{"get 5xx", http.StatusInternalServerError, ""},
		{"unparseable remote", http.StatusOK, `{not json`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var writes []recordedRequest
			var gets []string
			a := newSuppressApplier(t, tt.getStatus, tt.getBody, &writes, &gets)
			op := Operation{
				Method: http.MethodPost, Path: ShellsCollection, Body: []byte(suppressShellCanonical),
				ChangeKind: ChangeCreated, EntityKind: EntityShell, ID: "urn:x:1",
			}
			if err := a.Apply(context.Background(), op); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(gets) != 1 {
				t.Fatalf("got %d GETs, want 1 (no retry on the suppression GET)", len(gets))
			}
			if len(writes) != 1 || writes[0].Method != http.MethodPost {
				t.Fatalf("writes = %+v, want one POST (fail open)", writes)
			}
		})
	}
}

func TestApply_SuppressNetworkErrorFailsOpen(t *testing.T) {
	// GETs go to a dead server; writes go to the live one. Simulated by an
	// applier whose GET target is closed immediately: instead, point the whole
	// applier at a server that hard-closes GET connections.
	var writes []recordedRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server does not support hijacking")
				return
			}
			conn, _, _ := hj.Hijack()
			_ = conn.Close() // abort mid-response → network error on the GET
			return
		}
		body, _ := io.ReadAll(r.Body)
		writes = append(writes, recordedRequest{Method: r.Method, Path: r.URL.EscapedPath(), Body: string(body)})
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	a, err := New(Config{
		BaseURL:   srv.URL,
		Semantics: testSem,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	op := Operation{
		Method: http.MethodPut, Path: ShellPath("urn:x:1"), Body: []byte(suppressShellCanonical),
		ChangeKind: ChangeUpdated, EntityKind: EntityShell, ID: "urn:x:1",
	}
	if err := a.Apply(context.Background(), op); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(writes) != 1 || writes[0].Method != http.MethodPut {
		t.Fatalf("writes = %+v, want one PUT (fail open on GET network error)", writes)
	}
}

func TestApply_SuppressDisabledDoesNoGet(t *testing.T) {
	var reqs []recordedRequest
	a, _ := newApplier(t, []int{http.StatusOK}, &reqs) // suppression disabled
	op := Operation{
		Method: http.MethodPut, Path: ShellPath("urn:x:1"), Body: []byte(suppressShellCanonical),
		ChangeKind: ChangeUpdated, EntityKind: EntityShell, ID: "urn:x:1",
	}
	if err := a.Apply(context.Background(), op); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(reqs) != 1 || reqs[0].Method != http.MethodPut {
		t.Fatalf("reqs = %+v, want exactly one PUT and no GET", reqs)
	}
}

func TestApply_DeleteDoesNoGet(t *testing.T) {
	var writes []recordedRequest
	var gets []string
	a := newSuppressApplier(t, http.StatusOK, suppressShellReordered, &writes, &gets)
	op := Operation{
		Method: http.MethodDelete, Path: ShellPath("urn:x:1"),
		ChangeKind: ChangeDeleted, EntityKind: EntityShell, ID: "urn:x:1",
	}
	if err := a.Apply(context.Background(), op); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(gets) != 0 {
		t.Fatalf("gets = %v, want none for a delete", gets)
	}
	if len(writes) != 1 || writes[0].Method != http.MethodDelete {
		t.Fatalf("writes = %+v, want one DELETE", writes)
	}
}

func TestLoadSuppressNoop(t *testing.T) {
	t.Setenv("APPLY_BASYX_SUPPRESS_NOOP", "")
	if v, err := LoadSuppressNoop(); err != nil || v != DefaultSuppressNoop {
		t.Fatalf("unset: got %v, %v", v, err)
	}
	t.Setenv("APPLY_BASYX_SUPPRESS_NOOP", "false")
	if v, err := LoadSuppressNoop(); err != nil || v {
		t.Fatalf("false: got %v, %v", v, err)
	}
	t.Setenv("APPLY_BASYX_SUPPRESS_NOOP", "true")
	if v, err := LoadSuppressNoop(); err != nil || !v {
		t.Fatalf("true: got %v, %v", v, err)
	}
	t.Setenv("APPLY_BASYX_SUPPRESS_NOOP", "nope")
	if _, err := LoadSuppressNoop(); err == nil {
		t.Fatal("invalid value: want error")
	}
}

func TestNew_RequiresBaseURL(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New without BaseURL: want error")
	}
}
