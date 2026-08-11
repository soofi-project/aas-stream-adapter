package writepath

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// patchRecorder serves PATCH .../$value, recording each request's path and
// body. failAfter > 0 makes every request after that many succeed return 500.
type patchRecorder struct {
	mu        sync.Mutex
	paths     []string
	bodies    []string
	failAfter int
}

func (rec *patchRecorder) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || !strings.HasSuffix(r.URL.Path, "/$value") {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		rec.mu.Lock()
		rec.paths = append(rec.paths, r.URL.Path)
		rec.bodies = append(rec.bodies, string(body))
		n := len(rec.bodies)
		rec.mu.Unlock()
		if rec.failAfter > 0 && n > rec.failAfter {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (rec *patchRecorder) count() int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return len(rec.bodies)
}

// bodiesByPath groups the recorded bodies by request path, in arrival order.
func (rec *patchRecorder) bodiesByPath() map[string][]string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	out := map[string][]string{}
	for i, p := range rec.paths {
		out[p] = append(out[p], rec.bodies[i])
	}
	return out
}

var testTargets = []Target{
	{SubmodelID: "sm-1", ElementPath: "A", ValueType: "xs:int"},
	{SubmodelID: "sm-1", ElementPath: "B", ValueType: "xs:double"},
	{SubmodelID: "sm-2", ElementPath: "C", ValueType: "xs:string"},
}

func TestRunCell_OpCountsRespected(t *testing.T) {
	rec := &patchRecorder{}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	cell, err := NewLoadGen(matrix.NewBasyxAPI(srv.URL), testTargets).RunCell(4, 10, 30)
	if err != nil {
		t.Fatalf("RunCell: %v", err)
	}
	if got := rec.count(); got != 40 {
		t.Errorf("total PATCH requests = %d, want 40 (10 warmup + 30 measured)", got)
	}
	if cell.Ops != 30 {
		t.Errorf("cell.Ops = %d, want 30 (warmup discarded)", cell.Ops)
	}
	if cell.Concurrency != 4 {
		t.Errorf("cell.Concurrency = %d, want 4", cell.Concurrency)
	}
	if cell.Throughput <= 0 {
		t.Errorf("cell.Throughput = %v, want > 0", cell.Throughput)
	}
	// p50 > 0 is not asserted: Go's monotonic clock on Windows has ~0.5 ms
	// granularity, so sub-millisecond localhost PATCHes can measure as 0.
	if cell.P95 < cell.P50 || cell.P99 < cell.P95 {
		t.Errorf("percentiles not ordered: p50=%v p95=%v p99=%v", cell.P50, cell.P95, cell.P99)
	}
}

func TestRunCell_EveryWriteChangesTheValue(t *testing.T) {
	rec := &patchRecorder{}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	// Two cells on the same generator: consecutive writes to one element
	// must differ across the cell boundary too, or the next cell's first
	// write can be a no-op.
	gen := NewLoadGen(matrix.NewBasyxAPI(srv.URL), testTargets)
	if _, err := gen.RunCell(2, 5, 20); err != nil {
		t.Fatalf("RunCell: %v", err)
	}
	if _, err := gen.RunCell(2, 5, 20); err != nil {
		t.Fatalf("RunCell (second cell): %v", err)
	}
	for path, bodies := range rec.bodiesByPath() {
		for i := 1; i < len(bodies); i++ {
			if bodies[i] == bodies[i-1] {
				t.Fatalf("no-op write to %s: body %q repeated at positions %d/%d — every write must change the value", path, bodies[i], i-1, i)
			}
		}
	}
}

func TestRunCell_BooleanAlternatesWithEvenWorkingSet(t *testing.T) {
	// Regression: with an even working set and round-robin by op index, a
	// GLOBAL counter's parity is constant per target, so a boolean target
	// would receive the same value on every write. The counter must be
	// per-target.
	rec := &patchRecorder{}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	targets := []Target{
		{SubmodelID: "sm-1", ElementPath: "Count", ValueType: "xs:int"},
		{SubmodelID: "sm-1", ElementPath: "Active", ValueType: "xs:boolean"},
	}
	if _, err := NewLoadGen(matrix.NewBasyxAPI(srv.URL), targets).RunCell(1, 0, 8); err != nil {
		t.Fatalf("RunCell: %v", err)
	}
	for path, bodies := range rec.bodiesByPath() {
		if !strings.Contains(path, "Active") {
			continue
		}
		if len(bodies) != 4 {
			t.Fatalf("boolean target got %d writes, want 4", len(bodies))
		}
		for i := 1; i < len(bodies); i++ {
			if bodies[i] == bodies[i-1] {
				t.Fatalf("boolean no-op write: bodies = %v", bodies)
			}
		}
	}
}

func TestRunCell_TargetsHitRoundRobin(t *testing.T) {
	rec := &patchRecorder{}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	if _, err := NewLoadGen(matrix.NewBasyxAPI(srv.URL), testTargets).RunCell(1, 0, 9); err != nil {
		t.Fatalf("RunCell: %v", err)
	}
	perPath := map[string]int{}
	for _, p := range rec.paths {
		perPath[p]++
	}
	if len(perPath) != len(testTargets) {
		t.Fatalf("distinct paths = %d, want %d (all targets hit): %v", len(perPath), len(testTargets), perPath)
	}
	for p, n := range perPath {
		if n != 3 {
			t.Errorf("path %s hit %d times, want 3 (round-robin over 9 ops)", p, n)
		}
	}
}

func TestRunCell_ErrorAbortsCell(t *testing.T) {
	rec := &patchRecorder{failAfter: 5}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	if _, err := NewLoadGen(matrix.NewBasyxAPI(srv.URL), testTargets).RunCell(2, 0, 100); err == nil {
		t.Fatal("RunCell: want error when a PATCH fails, got nil")
	}
	if got := rec.count(); got >= 100 {
		t.Errorf("requests after failure = %d, want the cell to abort early", got)
	}
}

func TestRunSweep_OneCellPerConcurrencyLevel(t *testing.T) {
	rec := &patchRecorder{}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	cells, err := NewLoadGen(matrix.NewBasyxAPI(srv.URL), testTargets).RunSweep([]int{1, 2, 5}, 2, 10, t.Logf)
	if err != nil {
		t.Fatalf("RunSweep: %v", err)
	}
	if len(cells) != 3 {
		t.Fatalf("len(cells) = %d, want 3", len(cells))
	}
	for i, n := range []int{1, 2, 5} {
		if cells[i].Concurrency != n {
			t.Errorf("cells[%d].Concurrency = %d, want %d", i, cells[i].Concurrency, n)
		}
	}
	if got := rec.count(); got != 3*(2+10) {
		t.Errorf("total PATCH requests = %d, want %d", got, 3*(2+10))
	}
}

func TestRenderValue_TypeCorrect(t *testing.T) {
	cases := []struct {
		valueType string
		counter   uint64
		want      string
	}{
		{"xs:int", 7, "7"},
		{"xs:integer", 8, "8"},
		{"xs:long", 9, "9"},
		{"xs:double", 7, "7.0"},
		{"xs:float", 8, "8.0"},
		{"xs:decimal", 9, "9.0"},
		{"xs:boolean", 7, "true"},
		{"xs:boolean", 8, "false"},
		{"xs:string", 7, "v-7"},
		{"", 7, "v-7"},
	}
	for _, c := range cases {
		if got := renderValue(c.valueType, c.counter); got != c.want {
			t.Errorf("renderValue(%q, %d) = %q, want %q", c.valueType, c.counter, got, c.want)
		}
	}
}

func TestRenderable(t *testing.T) {
	for _, vt := range []string{"xs:int", "xs:double", "xs:boolean", "xs:string", ""} {
		if !renderable(vt) {
			t.Errorf("renderable(%q) = false, want true", vt)
		}
	}
	for _, vt := range []string{"xs:dateTime", "xs:date", "xs:duration", "xs:hexBinary", "xs:anyURI"} {
		if renderable(vt) {
			t.Errorf("renderable(%q) = true, want false — no lexically valid rendering exists", vt)
		}
	}
}

// The exported wrapper exists so a dataset scanner picking PATCH targets
// applies this package's rule instead of keeping a second copy of the list
// that could drift from renderValue.
func TestRenderableExportedAgreesWithInternal(t *testing.T) {
	for _, vt := range []string{"xs:int", "xs:double", "xs:boolean", "xs:string", "", "xs:dateTime", "xs:hexBinary"} {
		if Renderable(vt) != renderable(vt) {
			t.Errorf("Renderable(%q) = %v, want %v", vt, Renderable(vt), renderable(vt))
		}
	}
}
