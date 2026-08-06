package writepath

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
