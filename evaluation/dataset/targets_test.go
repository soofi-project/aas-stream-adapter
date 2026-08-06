package dataset

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestTargetsMatchTheGeneratedDataset(t *testing.T) {
	p := DefaultParams(5, 13)
	targets := Targets(p, 20)
	if len(targets) != 20 {
		t.Fatalf("targets = %d, want 20", len(targets))
	}

	// Every target must name a submodel that generation actually produces,
	// and an element that exists in it — otherwise the sweep PATCHes 404s.
	elementsBySubmodel := map[string]map[string]string{}
	for shellIdx := range p.Shells {
		for _, sm := range GenerateBundle(p, shellIdx).Submodels {
			byPath := map[string]string{}
			for _, el := range sm["submodelElements"].([]map[string]any) {
				if el["modelType"] == "Property" {
					byPath[el["idShort"].(string)] = el["valueType"].(string)
				}
			}
			elementsBySubmodel[sm["id"].(string)] = byPath
		}
	}

	for _, tgt := range targets {
		elements, ok := elementsBySubmodel[tgt.SubmodelID]
		if !ok {
			t.Errorf("target names submodel %q, which the generator does not produce", tgt.SubmodelID)
			continue
		}
		valueType, ok := elements[tgt.ElementPath]
		if !ok {
			t.Errorf("submodel %q has no top-level Property %q", tgt.SubmodelID, tgt.ElementPath)
			continue
		}
		if valueType != tgt.ValueType {
			t.Errorf("%s/%s: target says %q, generated element is %q",
				tgt.SubmodelID, tgt.ElementPath, tgt.ValueType, valueType)
		}
	}
}

func TestTargetsAreUnique(t *testing.T) {
	targets := Targets(DefaultParams(4, 1), 40)
	seen := map[Target]bool{}
	for _, tgt := range targets {
		if seen[tgt] {
			t.Errorf("duplicate target %+v", tgt)
		}
		seen[tgt] = true
	}
}

func TestTargetsSpreadAcrossShellsFirst(t *testing.T) {
	// The first Shells targets should land on distinct submodels, so a small
	// working set is not concentrated in one shell.
	p := DefaultParams(10, 2)
	targets := Targets(p, 10)
	seen := map[string]bool{}
	for _, tgt := range targets {
		seen[tgt.SubmodelID] = true
	}
	if len(seen) != 10 {
		t.Errorf("10 targets cover %d distinct submodels, want 10", len(seen))
	}
}

func TestTargetsCappedByDatasetSize(t *testing.T) {
	p := DefaultParams(1, 1)
	max := p.SubmodelsPerShell * p.ElementsPerSubmodel
	if got := len(Targets(p, max+50)); got != max {
		t.Errorf("targets = %d, want %d (the dataset has no more)", got, max)
	}
}

func TestTargetsRejectsNonPositiveCount(t *testing.T) {
	if got := Targets(DefaultParams(1, 1), 0); got != nil {
		t.Errorf("Targets(_, 0) = %v, want nil", got)
	}
}

func TestWriteTargetsProducesTheWireForm(t *testing.T) {
	path := filepath.Join(t.TempDir(), "targets.json")
	p := DefaultParams(3, 4)
	if err := WriteTargets(path, p, 5); err != nil {
		t.Fatalf("WriteTargets: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got []map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("written file is not valid JSON: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("entries = %d, want 5", len(got))
	}
	for _, key := range []string{"submodel_id", "element_path", "value_type"} {
		if _, ok := got[0][key]; !ok {
			t.Errorf("entry is missing the %q field the harness reads", key)
		}
	}
}

func TestWriteTargetsRejectsZeroCount(t *testing.T) {
	if err := WriteTargets(filepath.Join(t.TempDir(), "t.json"), DefaultParams(1, 1), 0); err == nil {
		t.Fatal("WriteTargets accepted count=0")
	}
}
