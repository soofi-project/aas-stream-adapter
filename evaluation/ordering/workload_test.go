package ordering

import (
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/evaluation/dataset"
)

func TestParseWorkload(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want WorkloadKind
	}{
		{"", WorkloadValueSweep},
		{"value-sweep", WorkloadValueSweep},
		{"  Rename ", WorkloadRename},
		{"DELETE", WorkloadDelete},
		{"NESTED", WorkloadNested},
	} {
		got, err := ParseWorkload(tc.in)
		if err != nil {
			t.Errorf("ParseWorkload(%q): %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseWorkload(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if _, err := ParseWorkload("renmae"); err == nil {
		t.Error("ParseWorkload accepted a misspelt workload — a typo would silently run the value sweep " +
			"and report the addressing workload as finding nothing")
	}
}

func TestLoadConfig_WorkloadDefaultsToTheValueSweep(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Workload != WorkloadValueSweep {
		t.Errorf("Workload = %q, want %q", cfg.Workload, WorkloadValueSweep)
	}
}

func TestLoadConfig_RejectsUnknownWorkload(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{"ORDERING_CONFIG": "a", "ORDERING_WORKLOAD": "reneme"}))
	if err == nil {
		t.Fatal("LoadConfig accepted an unknown ORDERING_WORKLOAD")
	}
}

// The rename workload's probe path must follow the collection, because
// everything else in the run — the ground truth, the extractors, the MQTT topic
// — is named after it. A path that stayed on the old collection would have the
// writer PATCHing a 404 for the whole second half of the phase.
func TestRenameWorkload_ElementPathFollowsTheCollection(t *testing.T) {
	w := NewRenameWorkload(nil, "urn:sm:probe")
	before := w.ElementPath()
	if before != RenameCollectionIDShort+"."+RenameProbeIDShort {
		t.Fatalf("initial path = %q, want %q", before, RenameCollectionIDShort+"."+RenameProbeIDShort)
	}

	w.collection = w.renamedTo
	after := w.ElementPath()
	if after == before {
		t.Fatal("the path did not move with the collection")
	}
	if lastPathSegment(after) != lastPathSegment(before) {
		t.Errorf("the leaf idShort changed from %q to %q — renaming the probe itself would change "+
			"the handle the harness identifies it by, which is why the *container* is renamed",
			lastPathSegment(before), lastPathSegment(after))
	}
}

// The nested workload's probe must live inside the dataset's Payload container:
// that placement is the whole point of the workload, so a path that left the
// container would silently measure a top-level probe and report the ticket's
// trap-table artifact as a backend property.
func TestNestedWorkload_ElementPathLivesInThePayloadContainer(t *testing.T) {
	w := NewNestedWorkload(nil, "urn:sm:probe")
	if got := w.ElementPath(); got != dataset.PayloadContainer+"."+NestedProbeIDShort {
		t.Fatalf("element path = %q, want %q", got, dataset.PayloadContainer+"."+NestedProbeIDShort)
	}
	if lastPathSegment(w.ElementPath()) != NestedProbeIDShort {
		t.Errorf("leaf = %q, want %q — the extractors identify the probe by its trailing idShort",
			lastPathSegment(w.ElementPath()), NestedProbeIDShort)
	}
}

// The nested probe must never replace the filler: the container's filler is
// what makes the placement worth measuring, and a probe that displaced it would
// shrink the submodel instead of nesting inside it. This is guaranteed by
// Prepare only ever *appending* to the container's child list.
func TestAppendProbeToCollection_AppendsWhenAbsent(t *testing.T) {
	probe := probeProperty("OrderingProbe")
	children := []any{
		map[string]any{"modelType": "Property", "idShort": "Filler_0000", "valueType": "xs:string", "value": "x"},
	}
	out, appended, err := appendProbeToCollection(children, probe)
	if err != nil {
		t.Fatalf("appendProbeToCollection: %v", err)
	}
	if !appended {
		t.Error("appended = false although the probe was absent")
	}
	if len(out) != len(children)+1 {
		t.Fatalf("child list length = %d, want %d", len(out), len(children)+1)
	}
	last, ok := out[len(out)-1].(map[string]any)
	if !ok || last["idShort"] != "OrderingProbe" {
		t.Errorf("the probe was not appended at the end: %v", out[len(out)-1])
	}
}

// The append must be idempotent: a Prepare re-run after a partially failed
// nested create would otherwise duplicate the probe, and every PATCH would then
// land on whichever element the ground truth picks first — a silent second
// writer on the run's own element.
func TestAppendProbeToCollection_DoesNotDuplicateAnExistingProbe(t *testing.T) {
	probe := probeProperty("OrderingProbe")
	children := []any{
		map[string]any{"modelType": "Property", "idShort": "Filler_0000", "valueType": "xs:string", "value": "x"},
		probe,
	}
	out, appended, err := appendProbeToCollection(children, probe)
	if err != nil {
		t.Fatalf("appendProbeToCollection: %v", err)
	}
	if appended {
		t.Error("appended = true although the probe was already present")
	}
	if len(out) != len(children) {
		t.Errorf("child list length = %d, want %d (unchanged)", len(out), len(children))
	}
}

// A collection whose child list is not an array is a corrupt repository, and
// the probe cannot be placed — the failure must say so rather than silently
// proceeding with a probe that was never created.
func TestAppendProbeToCollection_RejectsANonArrayChildList(t *testing.T) {
	_, _, err := appendProbeToCollection(map[string]any{"not": "a list"}, probeProperty("OrderingProbe"))
	if err == nil {
		t.Fatal("appendProbeToCollection accepted a non-array child list")
	}
}

// placementName is what the size-axis renderer keys on: the value sweep (and
// the empty default of files written before workloads were recorded) is a
// top-level probe, the nested workload is a nested one, and the identity
// workloads measure nothing the size axis is about.
func TestPlacementName(t *testing.T) {
	for _, tc := range []struct {
		workload string
		want     string
		wantOK   bool
	}{
		{"", "top-level", true},
		{string(WorkloadValueSweep), "top-level", true},
		{string(WorkloadNested), "nested", true},
		{string(WorkloadRename), "", false},
		{string(WorkloadDelete), "", false},
	} {
		got, ok := placementName(tc.workload)
		if ok != tc.wantOK || (ok && got != tc.want) {
			t.Errorf("placementName(%q) = %q, %v; want %q, %v", tc.workload, got, ok, tc.want, tc.wantOK)
		}
	}
}

// The bridge arm's BasicEventElement observes a top-level property, so a
// nested probe is refused before anything is written: the bridge would route
// none of its events, and the arm would read as total loss.
func TestEnsureProbeBEE_RefusesNestedProbe(t *testing.T) {
	err := ensureProbeBEE(nil, Config{SubmodelID: "sm", ElementPath: "Payload.OrderingProbe"})
	if err == nil || !strings.Contains(err.Error(), "nested") {
		t.Fatalf("err = %v, want a refusal of the nested probe", err)
	}
}
