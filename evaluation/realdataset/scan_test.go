package realdataset

import (
	"os"
	"path/filepath"
	"testing"
)

// writeEnv writes an AAS environment JSON file into dir.
func writeEnv(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// envOneShell is a minimal environment: one shell, one submodel, one top-level
// Property plus one nested collection, and one concept description.
func envOneShell(shell, submodel, prop, valueType, cdID, cdText string) string {
	return `{
  "assetAdministrationShells": [{"id": "` + shell + `", "modelType": "AssetAdministrationShell"}],
  "submodels": [{
    "id": "` + submodel + `",
    "modelType": "Submodel",
    "submodelElements": [
      {"modelType": "Property", "idShort": "` + prop + `", "valueType": "` + valueType + `", "value": "x"},
      {"modelType": "SubmodelElementCollection", "idShort": "Nested", "value": [
        {"modelType": "Property", "idShort": "Buried", "valueType": "xs:string", "value": "y"}
      ]}
    ]
  }],
  "conceptDescriptions": [{"id": "` + cdID + `", "modelType": "ConceptDescription", "idShort": "` + cdText + `"}]
}`
}

func TestScanCollectsTopLevelProperties(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "OrderNumber", "xs:string", "cd:1", "One"))

	rep, err := Scan(dir, Options{TargetsPerFile: 10})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	if rep.Files != 1 || rep.Shells != 1 || rep.Submodels != 1 {
		t.Fatalf("counts: files=%d shells=%d submodels=%d, want 1/1/1", rep.Files, rep.Shells, rep.Submodels)
	}
	if len(rep.Targets) != 1 {
		t.Fatalf("targets: got %d, want 1: %+v", len(rep.Targets), rep.Targets)
	}
	got := rep.Targets[0]
	if got.SubmodelID != "sm:a" || got.ElementPath != "OrderNumber" || got.ValueType != "xs:string" {
		t.Errorf("target = %+v, want sm:a/OrderNumber/xs:string", got)
	}
}

func TestScanSkipsNonRenderableValueTypes(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "ValidFrom", "xs:dateTime", "cd:1", "One"))

	rep, err := Scan(dir, Options{TargetsPerFile: 10})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(rep.Targets) != 0 {
		t.Fatalf("targets: got %+v, want none — xs:dateTime cannot be rendered by the load generator", rep.Targets)
	}
	if rep.FilesWithoutTarget != 1 {
		t.Errorf("FilesWithoutTarget = %d, want 1", rep.FilesWithoutTarget)
	}
}

func TestScanTargetsPerFileSpreadsAcrossFiles(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "b.json", envOneShell("shell:b", "sm:b", "P", "xs:string", "cd:1", "One"))

	rep, err := Scan(dir, Options{TargetsPerFile: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(rep.Targets) != 2 {
		t.Fatalf("targets: got %d, want one per file", len(rep.Targets))
	}
	if rep.Targets[0].SubmodelID == rep.Targets[1].SubmodelID {
		t.Errorf("both targets on %s — the working set must spread across shells", rep.Targets[0].SubmodelID)
	}
}

func TestScanMaxTargetsCapsTheWorkingSetButNotTheScan(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "b.json", envOneShell("shell:b", "sm:b", "P", "xs:string", "cd:1", "One"))

	rep, err := Scan(dir, Options{TargetsPerFile: 1, MaxTargets: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(rep.Targets) != 1 {
		t.Errorf("targets = %d, want 1 (capped)", len(rep.Targets))
	}
	// The duplicate-id answer is only valid over the whole folder, so the
	// scan must not stop at the cap.
	if rep.Files != 2 || rep.Submodels != 2 {
		t.Errorf("files=%d submodels=%d, want 2/2 — the cap must not end the scan", rep.Files, rep.Submodels)
	}
	if rep.FilesWithoutTarget != 0 {
		t.Errorf("FilesWithoutTarget = %d, want 0 — b.json has a usable target, it was only left out by the cap", rep.FilesWithoutTarget)
	}
}

func TestScanReportsDuplicateSubmodelIDsAcrossFiles(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:shared", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "b.json", envOneShell("shell:b", "sm:shared", "P", "xs:string", "cd:1", "One"))

	rep, err := Scan(dir, Options{TargetsPerFile: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(rep.DuplicateSubmodelIDs) != 1 {
		t.Fatalf("DuplicateSubmodelIDs = %+v, want one entry", rep.DuplicateSubmodelIDs)
	}
	dup := rep.DuplicateSubmodelIDs[0]
	if dup.ID != "sm:shared" {
		t.Errorf("duplicate id = %q, want sm:shared", dup.ID)
	}
	if len(dup.Files) != 2 || dup.Files[0] != "a.json" || dup.Files[1] != "b.json" {
		t.Errorf("duplicate files = %v, want [a.json b.json]", dup.Files)
	}
}

func TestScanCountsConceptDescriptionDuplication(t *testing.T) {
	dir := t.TempDir()
	// cd:1 appears in both files with identical content; cd:2 only in b.json.
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "b.json", `{
  "assetAdministrationShells": [{"id": "shell:b", "modelType": "AssetAdministrationShell"}],
  "submodels": [],
  "conceptDescriptions": [
    {"id": "cd:1", "modelType": "ConceptDescription", "idShort": "One"},
    {"id": "cd:2", "modelType": "ConceptDescription", "idShort": "Two"}
  ]
}`)

	rep, err := Scan(dir, Options{TargetsPerFile: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if rep.ConceptDescriptionOccurrences != 3 {
		t.Errorf("occurrences = %d, want 3", rep.ConceptDescriptionOccurrences)
	}
	if rep.DistinctConceptDescriptions != 2 {
		t.Errorf("distinct = %d, want 2", rep.DistinctConceptDescriptions)
	}
	if len(rep.ConflictingConceptDescriptions) != 0 {
		t.Errorf("conflicting = %v, want none — the duplicate is byte-identical", rep.ConflictingConceptDescriptions)
	}
}

func TestScanFlagsConceptDescriptionsWithDifferingContent(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "b.json", envOneShell("shell:b", "sm:b", "P", "xs:string", "cd:1", "Different"))

	rep, err := Scan(dir, Options{TargetsPerFile: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(rep.ConflictingConceptDescriptions) != 1 || rep.ConflictingConceptDescriptions[0] != "cd:1" {
		t.Fatalf("conflicting = %v, want [cd:1] — last-write-wins is not a no-op for it", rep.ConflictingConceptDescriptions)
	}
}

func TestScanIgnoresFilesWithOtherExtensions(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "a.json", envOneShell("shell:a", "sm:a", "P", "xs:string", "cd:1", "One"))
	writeEnv(t, dir, "notes.txt", "not an environment")

	rep, err := Scan(dir, Options{TargetsPerFile: 1})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if rep.Files != 1 {
		t.Errorf("Files = %d, want 1", rep.Files)
	}
	if rep.SkippedFiles != 1 {
		t.Errorf("SkippedFiles = %d, want 1 — a folder of .aasx packages must not scan as empty silently", rep.SkippedFiles)
	}
}

func TestScanReportsUnparsableFile(t *testing.T) {
	dir := t.TempDir()
	writeEnv(t, dir, "broken.json", "{not json")

	_, err := Scan(dir, Options{TargetsPerFile: 1})
	if err == nil {
		t.Fatal("Scan: got nil error for an unparsable environment file")
	}
}
