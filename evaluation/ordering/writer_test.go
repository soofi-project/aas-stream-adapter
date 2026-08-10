package ordering

import (
	"errors"
	"sync"
	"testing"
)

// fakePatcher records every PATCH the writer issues, in the order it observed
// them.
type fakePatcher struct {
	mu     sync.Mutex
	calls  []patchCall
	failAt int // 1-based call index that fails; 0 = never
}

type patchCall struct {
	submodelID string
	value      any
	path       []string
}

func (f *fakePatcher) PatchElementValue(submodelID string, value any, path ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, patchCall{submodelID, value, path})
	if f.failAt > 0 && len(f.calls) == f.failAt {
		return errors.New("boom")
	}
	return nil
}

func TestEncodeValue_RoundTrips(t *testing.T) {
	for _, tc := range []struct{ session, seq int }{{0, 1}, {3, 7}, {49, 999999}} {
		v := EncodeValue(tc.session, tc.seq)
		session, seq := DecodeValue(v)
		if session != tc.session || seq != tc.seq {
			t.Errorf("EncodeValue(%d,%d)=%d decodes to (%d,%d)", tc.session, tc.seq, v, session, seq)
		}
	}
}

func TestEncodeValue_IsMonotonicWithinASession(t *testing.T) {
	if EncodeValue(2, 5) >= EncodeValue(2, 6) {
		t.Error("values are not monotonic within a session")
	}
}

func TestEncodeValue_IsUniqueAcrossSessions(t *testing.T) {
	// Uniqueness is what lets an event be attributed to exactly one commit —
	// and what keeps MongoDB from suppressing a byte-identical write.
	seen := map[int64]bool{}
	for session := 0; session < 8; session++ {
		for seq := 1; seq <= 50; seq++ {
			v := EncodeValue(session, seq)
			if seen[v] {
				t.Fatalf("value %d issued twice", v)
			}
			seen[v] = true
		}
	}
}

func TestWriter_IssuesTheRequestedNumberOfWrites(t *testing.T) {
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	res, err := w.Run(4, 10)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(api.calls) != 10 {
		t.Errorf("issued %d PATCHes, want 10", len(api.calls))
	}
	if len(res.Issued) != 10 {
		t.Errorf("reported %d issued values, want 10", len(res.Issued))
	}
	if res.Sessions != 4 || res.Ops != 10 {
		t.Errorf("result = %+v, want 4 sessions / 10 ops", res)
	}
}

func TestWriter_TargetsOneElementFromEverySession(t *testing.T) {
	// A working set would spread the load and remove the contention that is
	// the whole measurement.
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	if _, err := w.Run(3, 9); err != nil {
		t.Fatalf("Run: %v", err)
	}

	for i, c := range api.calls {
		if c.submodelID != "urn:submodel:probe" {
			t.Fatalf("call %d hit submodel %q", i, c.submodelID)
		}
		if len(c.path) != 1 || c.path[0] != "OrderingProbe" {
			t.Fatalf("call %d hit element %v", i, c.path)
		}
	}
}

func TestWriter_IssuesDistinctValues(t *testing.T) {
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	res, err := w.Run(5, 40)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	seen := map[int64]bool{}
	for _, v := range res.Issued {
		if seen[v] {
			t.Fatalf("value %d issued twice", v)
		}
		seen[v] = true
	}
}

func TestWriter_ConsecutivePhasesIssueDisjointValues(t *testing.T) {
	// The sweep drives one phase per concurrency level against the same
	// topics. If two levels reused session ids, a value could not be
	// attributed to a cell and the previous cell's leftovers would read as
	// duplicates in this one.
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	first, err := w.Run(2, 6)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	second, err := w.Run(3, 9)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	seen := map[int64]bool{}
	for _, v := range first.Issued {
		seen[v] = true
	}
	for _, v := range second.Issued {
		if seen[v] {
			t.Fatalf("value %d issued by both phases", v)
		}
	}
}

func TestWriter_SendsValuesAsDecimalStrings(t *testing.T) {
	// PATCH .../$value carries the value-only representation; a Property's is
	// the lexical form, and an integer valueType only accepts a plain integer.
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	if _, err := w.Run(1, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}

	got, ok := api.calls[0].value.(string)
	if !ok {
		t.Fatalf("value has type %T, want string", api.calls[0].value)
	}
	if got != "1" {
		t.Errorf("value = %q, want %q", got, "1")
	}
}

func TestWriter_AbortsOnTheFirstPatchError(t *testing.T) {
	// A half-failed arm must not silently produce a defect count: missing
	// writes would read as loss.
	api := &fakePatcher{failAt: 1}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	if _, err := w.Run(1, 10); err == nil {
		t.Fatal("expected the PATCH error to surface")
	}
}

func TestWriter_RejectsASessionSequenceBeyondTheEncodingSpace(t *testing.T) {
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	if _, err := w.Run(1, seqSpace+1); err == nil {
		t.Fatal("expected an error when a session would exceed the sequence space")
	}
	if len(api.calls) != 0 {
		t.Errorf("issued %d PATCHes before rejecting the run", len(api.calls))
	}
}

func TestWriter_RejectsMoreSessionsThanOps(t *testing.T) {
	api := &fakePatcher{}
	w := NewWriter(api, "urn:submodel:probe", "OrderingProbe")

	if _, err := w.Run(10, 5); err == nil {
		t.Fatal("expected an error when some sessions would write nothing")
	}
}
