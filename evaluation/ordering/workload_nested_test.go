package ordering

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/evaluation/dataset"
	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// fakeRepo models just enough of the submodel-elements surface for
// ensureNestedProbe: elements live at their dotted paths, a collection's
// children are also addressable at their own paths, and two switches force the
// fallback branches — the nested create failing (as it does on one runtime)
// and the nested probe GET failing even though the element exists (the shape
// of a partially applied create the container RMW must recognise as done).
type fakeRepo struct {
	mu       sync.Mutex
	elements map[string]map[string]any

	forceNestedCreateFail bool
	probeGetFails         bool

	puts    int
	patches int
	creates int
}

// register stores el under its own dotted path and, if el is a collection, its
// children under their own paths — mirroring how the real API makes children
// of a collection addressable.
func (r *fakeRepo) register(elemPath string, el map[string]any) {
	r.elements[elemPath] = el
	if children, ok := el["value"].([]any); ok {
		for _, child := range children {
			m, ok := child.(map[string]any)
			if !ok {
				continue
			}
			id, _ := m["idShort"].(string)
			if id == "" {
				continue
			}
			r.register(elemPath+"."+id, m)
		}
	}
}

func (r *fakeRepo) handler(w http.ResponseWriter, req *http.Request) {
	rest, ok := strings.CutPrefix(req.URL.Path, "/submodels/")
	if !ok {
		http.Error(w, "unknown path", http.StatusNotFound)
		return
	}
	segs := strings.Split(rest, "/")
	if len(segs) < 2 || segs[1] != "submodel-elements" {
		http.Error(w, "unknown path", http.StatusNotFound)
		return
	}
	path := ""
	if len(segs) > 2 {
		path = segs[2]
	}
	value := len(segs) > 3 && segs[3] == "$value"

	r.mu.Lock()
	defer r.mu.Unlock()

	switch {
	case req.Method == http.MethodGet && !value:
		if r.probeGetFails && path == dataset.PayloadContainer+"."+NestedProbeIDShort {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		el, ok := r.elements[path]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(el)
	case req.Method == http.MethodPatch && value:
		el, ok := r.elements[path]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		var v string
		if err := json.NewDecoder(req.Body).Decode(&v); err != nil {
			http.Error(w, "bad value", http.StatusBadRequest)
			return
		}
		el["value"] = v
		r.patches++
		w.WriteHeader(http.StatusNoContent)
	case req.Method == http.MethodPost:
		if path != "" && r.forceNestedCreateFail {
			http.Error(w, "nested create unsupported", http.StatusNotImplemented)
			return
		}
		var el map[string]any
		if err := json.NewDecoder(req.Body).Decode(&el); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		id, _ := el["idShort"].(string)
		elemPath := id
		if path != "" {
			elemPath = path + "." + id
		}
		r.register(elemPath, el)
		r.creates++
		w.WriteHeader(http.StatusCreated)
	case req.Method == http.MethodPut:
		var el map[string]any
		if err := json.NewDecoder(req.Body).Decode(&el); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		r.register(path, el)
		r.puts++
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unsupported", http.StatusMethodNotAllowed)
	}
}

// newFakeRepo spins up a fake serving the given initial state and returns it
// plus a BasyxAPI pointed at the server.
func newFakeRepo(t *testing.T, opts ...func(*fakeRepo)) (*fakeRepo, *matrix.BasyxAPI) {
	t.Helper()
	r := &fakeRepo{elements: map[string]map[string]any{}}
	for _, o := range opts {
		o(r)
	}
	srv := httptest.NewServer(http.HandlerFunc(r.handler))
	t.Cleanup(srv.Close)
	return r, matrix.NewBasyxAPI(srv.URL)
}

func fillerProperty(idShort string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": "xs:string", "value": "x"}
}

// collectionWith builds a Payload container carrying the given children.
func payloadCollection(children ...map[string]any) map[string]any {
	value := make([]any, 0, len(children))
	for _, c := range children {
		value = append(value, c)
	}
	return map[string]any{
		"modelType": "SubmodelElementCollection",
		"idShort":   dataset.PayloadContainer,
		"value":     value,
	}
}

func childrenOf(t *testing.T, repo *fakeRepo, path string) []any {
	t.Helper()
	el, ok := repo.elements[path]
	if !ok {
		t.Fatalf("no element at %q", path)
	}
	children, ok := el["value"].([]any)
	if !ok {
		t.Fatalf("element at %q has no []any child list: %v", path, el["value"])
	}
	return children
}

func valueOf(t *testing.T, repo *fakeRepo, path string) any {
	t.Helper()
	el, ok := repo.elements[path]
	if !ok {
		t.Fatalf("no element at %q", path)
	}
	return el["value"]
}

// The fast path: a previous run left the probe in place, so preparation must
// only reset it — never touch the container, which the RMW branches would.
func TestEnsureNestedProbe_FastPathResetsAnExistingProbe(t *testing.T) {
	probe := probeProperty(NestedProbeIDShort)
	repo, api := newFakeRepo(t, func(r *fakeRepo) {
		r.register(dataset.PayloadContainer, payloadCollection(fillerProperty("Filler_0000"), probe))
	})
	if err := ensureNestedProbe(api, Config{SubmodelID: "urn:sm:probe"}); err != nil {
		t.Fatalf("ensureNestedProbe: %v", err)
	}
	if repo.puts != 0 || repo.creates != 0 {
		t.Errorf("fast path wrote the container: %d PUTs, %d creates — an existing probe must only be reset",
			repo.puts, repo.creates)
	}
	if got := valueOf(t, repo, dataset.PayloadContainer+"."+NestedProbeIDShort); got != "0" {
		t.Errorf("probe value = %v, want \"0\"", got)
	}
	// The filler must be untouched.
	if got := childrenOf(t, repo, dataset.PayloadContainer); len(got) != 2 {
		t.Errorf("child count = %d, want 2 (filler + probe)", len(got))
	}
}

// The ordinary path on the runtime that cannot create nested elements: the
// probe is appended to the existing container via read-modify-write, keeping
// every filler child.
func TestEnsureNestedProbe_AppendsTheProbeToTheExistingContainer(t *testing.T) {
	repo, api := newFakeRepo(t,
		func(r *fakeRepo) { r.forceNestedCreateFail = true },
		func(r *fakeRepo) {
			r.register(dataset.PayloadContainer, payloadCollection(fillerProperty("Filler_0000"), fillerProperty("Filler_0001")))
		},
	)
	if err := ensureNestedProbe(api, Config{SubmodelID: "urn:sm:probe"}); err != nil {
		t.Fatalf("ensureNestedProbe: %v", err)
	}
	if repo.puts != 1 {
		t.Errorf("PUTs = %d, want exactly 1 (the container rewrite carrying the appended probe)", repo.puts)
	}
	if repo.creates != 0 {
		t.Errorf("creates = %d, want 0 (the container existed)", repo.creates)
	}
	children := childrenOf(t, repo, dataset.PayloadContainer)
	if len(children) != 3 {
		t.Fatalf("child count = %d, want 3 (two fillers + probe)", len(children))
	}
	if got := valueOf(t, repo, dataset.PayloadContainer+"."+NestedProbeIDShort); got != "0" {
		t.Errorf("probe value = %v, want \"0\"", got)
	}
}

// Idempotency: a nested create that half-applied — the probe is in the
// container but not directly addressable, so the fast-path GET misses — must
// not be appended again. A duplicate probe would make the ground truth pick
// one of two elements per commit, a silent second writer on the run's own
// element.
func TestEnsureNestedProbe_DoesNotDuplicateAProbeLeftByAPartialCreate(t *testing.T) {
	repo, api := newFakeRepo(t,
		func(r *fakeRepo) { r.forceNestedCreateFail = true },
		func(r *fakeRepo) { r.probeGetFails = true },
		func(r *fakeRepo) {
			r.register(dataset.PayloadContainer, payloadCollection(fillerProperty("Filler_0000"), probeProperty(NestedProbeIDShort)))
		},
	)
	if err := ensureNestedProbe(api, Config{SubmodelID: "urn:sm:probe"}); err != nil {
		t.Fatalf("ensureNestedProbe: %v", err)
	}
	if repo.puts != 0 {
		t.Errorf("PUTs = %d, want 0 — the container already carries the probe and must not be rewritten", repo.puts)
	}
	children := childrenOf(t, repo, dataset.PayloadContainer)
	count := 0
	for _, c := range children {
		if m, ok := c.(map[string]any); ok && m["idShort"] == NestedProbeIDShort {
			count++
		}
	}
	if count != 1 {
		t.Errorf("probe children = %d, want exactly 1", count)
	}
	if got := valueOf(t, repo, dataset.PayloadContainer+"."+NestedProbeIDShort); got != "0" {
		t.Errorf("probe value = %v, want \"0\"", got)
	}
}

// A repository whose base submodel already met its size target may carry no
// Payload container at all; the placement then degrades to a container holding
// the probe alone rather than failing the run.
func TestEnsureNestedProbe_CreatesAContainerWhenTheSeedHasNone(t *testing.T) {
	repo, api := newFakeRepo(t, func(r *fakeRepo) { r.forceNestedCreateFail = true })
	if err := ensureNestedProbe(api, Config{SubmodelID: "urn:sm:probe"}); err != nil {
		t.Fatalf("ensureNestedProbe: %v", err)
	}
	if repo.creates != 1 {
		t.Errorf("creates = %d, want exactly 1 (the missing container)", repo.creates)
	}
	children := childrenOf(t, repo, dataset.PayloadContainer)
	if len(children) != 1 {
		t.Fatalf("child count = %d, want 1 (the probe alone)", len(children))
	}
	if got := valueOf(t, repo, dataset.PayloadContainer+"."+NestedProbeIDShort); got != "0" {
		t.Errorf("probe value = %v, want \"0\"", got)
	}
}
