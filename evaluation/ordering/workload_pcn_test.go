package ordering

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// pcnPost is one record POST as the server saw it.
type pcnPost struct {
	submodelID string
	parent     string
	raw        string
	record     map[string]any
}

// pcnFake serves the two calls the PCN workload makes — POST /submodels and
// POST /submodels/{b64url id}/submodel-elements/{parent} — and records them,
// decoding the submodel id from the path so the tests check the encoding the
// real API expects rather than trusting the client to agree with itself.
type pcnFake struct {
	mu        sync.Mutex
	submodels map[string]string // id → raw body
	order     []string          // submodel ids in creation order
	posts     []pcnPost
	failPosts bool
}

func (f *pcnFake) handler(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Method != http.MethodPost {
		http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		return
	}
	if req.URL.Path == "/submodels" {
		var sm map[string]any
		if err := json.Unmarshal(body, &sm); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		id, _ := sm["id"].(string)
		if _, dup := f.submodels[id]; dup {
			http.Error(w, "conflict", http.StatusConflict)
			return
		}
		f.submodels[id] = string(body)
		f.order = append(f.order, id)
		w.WriteHeader(http.StatusCreated)
		return
	}
	rest, ok := strings.CutPrefix(req.URL.Path, "/submodels/")
	segs := strings.Split(rest, "/")
	if !ok || len(segs) != 3 || segs[1] != "submodel-elements" {
		http.Error(w, "unknown path", http.StatusNotFound)
		return
	}
	idBytes, err := base64.URLEncoding.DecodeString(segs[0])
	if err != nil {
		http.Error(w, "submodel id is not padded base64url: "+err.Error(), http.StatusBadRequest)
		return
	}
	if _, ok := f.submodels[string(idBytes)]; !ok {
		http.Error(w, "no such submodel", http.StatusNotFound)
		return
	}
	if f.failPosts {
		http.Error(w, "boom", http.StatusInternalServerError)
		return
	}
	var rec map[string]any
	if err := json.Unmarshal(body, &rec); err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	f.posts = append(f.posts, pcnPost{submodelID: string(idBytes), parent: segs[2], raw: string(body), record: rec})
	w.WriteHeader(http.StatusCreated)
}

func newPCNFake(t *testing.T) (*pcnFake, *matrix.BasyxAPI) {
	t.Helper()
	f := &pcnFake{submodels: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	return f, matrix.NewBasyxAPI(srv.URL)
}

// preparedPCN returns a PCN workload with K submodels per cell, prepared for
// the given concurrency levels.
func preparedPCN(t *testing.T, k int, levels ...int) (*pcnFake, *PCNWorkload, Config) {
	t.Helper()
	f, api := newPCNFake(t)
	w := NewPCNWorkload(api, k)
	cfg := Config{Concurrency: levels, SubmodelID: "urn:sm:dataset", ElementPath: DefaultElementPath}
	if err := w.Prepare(api, &cfg); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	return f, w, cfg
}

// recordValue reads the probe value out of a POSTed record.
func recordValue(t *testing.T, p pcnPost) int64 {
	t.Helper()
	children, _ := p.record["value"].([]any)
	if len(children) != 1 {
		t.Fatalf("record %s has %d children, want 1", p.raw, len(children))
	}
	prop, _ := children[0].(map[string]any)
	v, err := strconv.ParseInt(prop["value"].(string), 10, 64)
	if err != nil {
		t.Fatalf("record %s: value is not a decimal integer: %v", p.raw, err)
	}
	return v
}

// The decided binding: no submodel is written by two sessions, and with K
// divisible by C every submodel receives at most ceil(ops/K) records.
func TestPCNWorkload_BindsEachSubmodelToOneSession(t *testing.T) {
	const k, ops = 10, 500
	for _, c := range []int{1, 10} {
		f, w, cfg := preparedPCN(t, k, c)
		if _, err := w.Run(1, 10); err != nil { // the gate's block
			t.Fatalf("gate Run: %v", err)
		}
		gatePosts := len(f.posts)
		phase, err := w.Run(c, ops)
		if err != nil {
			t.Fatalf("C=%d: Run: %v", c, err)
		}
		if len(phase.Issued) != ops {
			t.Fatalf("C=%d: issued %d, want %d", c, len(phase.Issued), ops)
		}
		cellBlock := map[string]bool{}
		for _, id := range cfg.SubmodelIDs[k : 2*k] {
			cellBlock[id] = true
		}
		perSubmodel := map[string]int{}
		writer := map[string]int{}
		for _, p := range f.posts[gatePosts:] {
			if !cellBlock[p.submodelID] {
				t.Fatalf("C=%d: wrote to %s outside the cell's block", c, p.submodelID)
			}
			perSubmodel[p.submodelID]++
			session, _ := DecodeValue(recordValue(t, p))
			if prev, seen := writer[p.submodelID]; seen && prev != session {
				t.Errorf("C=%d: submodel %s written by sessions %d and %d", c, p.submodelID, prev, session)
			}
			writer[p.submodelID] = session
		}
		limit := (ops + k - 1) / k
		for id, n := range perSubmodel {
			if n > limit {
				t.Errorf("C=%d: submodel %s got %d records, want <= %d", c, id, n, limit)
			}
		}
		if len(perSubmodel) != k {
			t.Errorf("C=%d: %d submodels written, want all %d", c, len(perSubmodel), k)
		}
	}
}

func TestPCNWorkload_RejectsFewerSubmodelsThanSessions(t *testing.T) {
	_, w, _ := preparedPCN(t, 5, 10)
	if _, err := w.Run(10, 100); err == nil {
		t.Fatal("Run accepted 10 sessions over 5 submodels — sessions would share a submodel")
	}
}

func TestLoadConfig_PCNSubmodels(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG": "a", "ORDERING_WORKLOAD": "pcn", "ORDERING_CONCURRENCY": "1,4,10"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Workload != WorkloadPCN || cfg.PCNSubmodels != 10 {
		t.Errorf("workload %q, K %d; want pcn, K = max concurrency 10", cfg.Workload, cfg.PCNSubmodels)
	}
	if _, err := LoadConfig(env(map[string]string{
		"ORDERING_CONFIG": "a", "ORDERING_WORKLOAD": "pcn", "ORDERING_CONCURRENCY": "1,10",
		"ORDERING_PCN_SUBMODELS": "5"})); err == nil {
		t.Error("LoadConfig accepted K=5 below the highest concurrency level 10")
	}
	cfg, err = LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.PCNSubmodels != 0 {
		t.Errorf("value sweep got K = %d, want 0", cfg.PCNSubmodels)
	}
}

// The record and submodel bodies must be the PCN shape BaSyx Go recognises,
// byte for byte where it matters: the empty Records list must be [] (not null),
// and the record carries exactly the probe Property as xs:string.
func TestPCNWorkload_SubmodelAndRecordShape(t *testing.T) {
	f, w, cfg := preparedPCN(t, 1, 1)
	sm := f.submodels[cfg.SubmodelIDs[0]]
	for _, want := range []string{
		`"semanticId":{"keys":[{"type":"GlobalReference","value":"0173-1#01-AHE582#003"}],"type":"ExternalReference"}`,
		`"submodelElements":[{"idShort":"Records","modelType":"SubmodelElementCollection","value":[]}]`,
		`"modelType":"Submodel"`,
	} {
		if !strings.Contains(sm, want) {
			t.Errorf("submodel body %s lacks %s", sm, want)
		}
	}

	if _, err := w.Run(1, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(f.posts) != 1 {
		t.Fatalf("posts = %d, want 1", len(f.posts))
	}
	p := f.posts[0]
	v := recordValue(t, p)
	s := strconv.FormatInt(v, 10)
	want := `{"idShort":"R` + s + `","modelType":"SubmodelElementCollection","value":[` +
		`{"idShort":"ManufacturerChangeID","modelType":"Property","value":"` + s + `","valueType":"xs:string"}]}`
	if strings.TrimSpace(p.raw) != want {
		t.Errorf("record body\n got %s\nwant %s", p.raw, want)
	}
	if p.parent != PCNRecordsIDShort {
		t.Errorf("record POSTed under %q, want %q", p.parent, PCNRecordsIDShort)
	}
}

// Every op's value is unique across cells, so the latency join can attribute
// each event to exactly one commit.
func TestPCNWorkload_ValuesUniqueAcrossCells(t *testing.T) {
	f, w, _ := preparedPCN(t, 10, 2, 10)
	for _, c := range []int{1, 2, 10} {
		if _, err := w.Run(c, 100); err != nil {
			t.Fatalf("Run(%d): %v", c, err)
		}
	}
	seen := map[int64]bool{}
	for _, p := range f.posts {
		v := recordValue(t, p)
		if seen[v] {
			t.Fatalf("value %d issued twice", v)
		}
		seen[v] = true
	}
	if len(seen) != 300 {
		t.Errorf("unique values = %d, want 300", len(seen))
	}
}

// One fresh block of K submodels per cell — the gate plus every level — and a
// cell beyond the prepared ones is an error, not a write into another cell's
// Records.
func TestPCNWorkload_FreshBlockPerCell(t *testing.T) {
	f, w, cfg := preparedPCN(t, 3, 1, 3)
	if len(cfg.SubmodelIDs) != 9 || len(f.order) != 9 {
		t.Fatalf("prepared %d ids, created %d submodels; want 3 cells x 3", len(cfg.SubmodelIDs), len(f.order))
	}
	for cell, c := range []int{1, 1, 3} {
		before := len(f.posts)
		if _, err := w.Run(c, 9); err != nil {
			t.Fatalf("cell %d: Run: %v", cell, err)
		}
		block := map[string]bool{}
		for _, id := range cfg.SubmodelIDs[cell*3 : cell*3+3] {
			block[id] = true
		}
		for _, p := range f.posts[before:] {
			if !block[p.submodelID] {
				t.Errorf("cell %d wrote to %s outside its block", cell, p.submodelID)
			}
		}
	}
	if _, err := w.Run(1, 1); err == nil {
		t.Error("Run beyond the prepared cells succeeded")
	}
}

func TestPCNWorkload_PrepareSetsConfig(t *testing.T) {
	_, w, cfg := preparedPCN(t, 4, 2, 4)
	if len(cfg.SubmodelIDs) != 12 {
		t.Fatalf("SubmodelIDs = %d, want 12", len(cfg.SubmodelIDs))
	}
	if cfg.SubmodelID != cfg.SubmodelIDs[0] {
		t.Errorf("SubmodelID = %q, want the first PCN submodel %q", cfg.SubmodelID, cfg.SubmodelIDs[0])
	}
	if cfg.ElementPath != PCNElementPath || lastPathSegment(cfg.ElementPath) != PCNProbeIDShort {
		t.Errorf("ElementPath = %q, want %q", cfg.ElementPath, PCNElementPath)
	}
	if w.Name() != "pcn" {
		t.Errorf("Name = %q, want pcn", w.Name())
	}
	// Ids are unique within the run and differ from another run's.
	_, _, other := preparedPCN(t, 4, 2, 4)
	ids := map[string]bool{}
	for _, id := range append(cfg.SubmodelIDs, other.SubmodelIDs...) {
		if ids[id] {
			t.Fatalf("submodel id %s used twice", id)
		}
		ids[id] = true
	}
}

// Two workloads created within one tick of the wall clock still get distinct
// prefixes: the clock alone repeats on Windows, whose resolution is 100 ns.
func TestPCNIDPrefix_DistinctWithinOneClockTick(t *testing.T) {
	now := time.Date(2026, 12, 6, 21, 0, 0, 0, time.UTC)
	if a, b := pcnIDPrefix(now, 1), pcnIDPrefix(now, 2); a == b {
		t.Errorf("same prefix %q for two workloads at one instant", a)
	}
	if a, b := pcnIDPrefix(now, 1), pcnIDPrefix(now.Add(time.Nanosecond), 1); a == b {
		t.Errorf("same prefix %q for two processes at different instants", a)
	}
}

// A failed POST fails the phase: missing records must not be scored as loss.
func TestPCNWorkload_PostErrorAbortsThePhase(t *testing.T) {
	f, w, _ := preparedPCN(t, 2, 2)
	f.mu.Lock()
	f.failPosts = true
	f.mu.Unlock()
	if _, err := w.Run(2, 10); err == nil {
		t.Fatal("Run returned no error although every POST failed")
	}
}

func TestParseWorkload_PCN(t *testing.T) {
	got, err := ParseWorkload(" PCN ")
	if err != nil || got != WorkloadPCN {
		t.Errorf("ParseWorkload(\" PCN \") = %q, %v; want pcn", got, err)
	}
	if _, ok := placementName(string(WorkloadPCN)); ok {
		t.Error("pcn workload placed on the size axis")
	}
}
