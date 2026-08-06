package writepath

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/evaluation/dataset"
)

func writeTargetsFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTargetRoundTripsThroughJSON(t *testing.T) {
	want := Target{SubmodelID: "urn:sm:1", ElementPath: "Signal_00", ValueType: "xs:double"}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got Target
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got != want {
		t.Errorf("round trip = %+v, want %+v", got, want)
	}
}

func TestLoadTargets(t *testing.T) {
	path := writeTargetsFile(t, `[
		{"submodel_id":"urn:sm:1","element_path":"Signal_00","value_type":"xs:double"},
		{"submodel_id":"urn:sm:2","element_path":"Signal_01","value_type":"xs:int"}
	]`)
	got, err := LoadTargets(path, 0)
	if err != nil {
		t.Fatalf("LoadTargets: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("targets = %d, want 2", len(got))
	}
	if got[0].SubmodelID != "urn:sm:1" || got[0].ElementPath != "Signal_00" {
		t.Errorf("first target = %+v", got[0])
	}
}

func TestLoadTargetsTruncatesToSize(t *testing.T) {
	path := writeTargetsFile(t, `[
		{"submodel_id":"a","element_path":"p","value_type":"xs:int"},
		{"submodel_id":"b","element_path":"p","value_type":"xs:int"},
		{"submodel_id":"c","element_path":"p","value_type":"xs:int"}
	]`)
	got, err := LoadTargets(path, 2)
	if err != nil {
		t.Fatalf("LoadTargets: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("targets = %d, want 2", len(got))
	}
}

func TestLoadTargetsKeepsAllWhenFileIsSmallerThanSize(t *testing.T) {
	path := writeTargetsFile(t, `[{"submodel_id":"a","element_path":"p","value_type":"xs:int"}]`)
	got, err := LoadTargets(path, 100)
	if err != nil {
		t.Fatalf("LoadTargets: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("targets = %d, want 1", len(got))
	}
}

func TestLoadTargetsRejectsUnrenderableValueType(t *testing.T) {
	// xs:dateTime is exactly what DiscoverWorkingSet skips; a hand-written
	// target file must not be able to smuggle one past the same rule.
	path := writeTargetsFile(t, `[{"submodel_id":"a","element_path":"p","value_type":"xs:dateTime"}]`)
	if _, err := LoadTargets(path, 0); err == nil {
		t.Fatal("LoadTargets accepted an unrenderable valueType")
	}
}

func TestLoadTargetsRejectsIncompleteEntries(t *testing.T) {
	for name, content := range map[string]string{
		"no submodel id":  `[{"submodel_id":"","element_path":"p","value_type":"xs:int"}]`,
		"no element path": `[{"submodel_id":"a","element_path":"","value_type":"xs:int"}]`,
	} {
		if _, err := LoadTargets(writeTargetsFile(t, content), 0); err == nil {
			t.Errorf("%s: LoadTargets returned nil", name)
		}
	}
}

func TestLoadTargetsRejectsEmptyAndMalformedFiles(t *testing.T) {
	if _, err := LoadTargets(writeTargetsFile(t, `[]`), 0); err == nil {
		t.Error("LoadTargets accepted an empty target list")
	}
	if _, err := LoadTargets(writeTargetsFile(t, `{not json`), 0); err == nil {
		t.Error("LoadTargets accepted a malformed file")
	}
	if _, err := LoadTargets(filepath.Join(t.TempDir(), "missing.json"), 0); err == nil {
		t.Error("LoadTargets accepted a missing file")
	}
}

// TestDatasetTargetsAreLoadable closes the coupling between the two Target
// types, which are related only by JSON field names and by the
// renderable-valueType rule. Each side is tested on its own; without this the
// pair could drift and the failure would surface mid-benchmark, after the
// dataset had already been seeded.
func TestDatasetTargetsAreLoadable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "targets.json")
	p := dataset.DefaultParams(20, 42)
	if err := dataset.WriteTargets(path, p, 50); err != nil {
		t.Fatalf("dataset.WriteTargets: %v", err)
	}

	got, err := LoadTargets(path, 50)
	if err != nil {
		t.Fatalf("LoadTargets rejected a file dataset.WriteTargets produced: %v", err)
	}
	if len(got) != 50 {
		t.Fatalf("targets = %d, want 50", len(got))
	}
	want := dataset.Targets(p, 50)
	for i := range want {
		if got[i].SubmodelID != want[i].SubmodelID ||
			got[i].ElementPath != want[i].ElementPath ||
			got[i].ValueType != want[i].ValueType {
			t.Fatalf("target %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestEveryGeneratedValueTypeIsRenderable is the other half of the coupling:
// if writepath's renderable list ever narrows, seeding would still succeed and
// LoadTargets would reject the file only at run time.
func TestEveryGeneratedValueTypeIsRenderable(t *testing.T) {
	p := dataset.DefaultParams(5, 1)
	p.ElementsPerSubmodel = 12 // wider than the value-type rotation, so all are used
	seen := map[string]bool{}
	for _, tgt := range dataset.Targets(p, 200) {
		seen[tgt.ValueType] = true
		if !renderable(tgt.ValueType) {
			t.Errorf("dataset generates valueType %q, which writepath cannot render", tgt.ValueType)
		}
	}
	if len(seen) < 2 {
		t.Errorf("only %d distinct value types exercised — the test is not covering the rotation", len(seen))
	}
}
