package ordering

import "testing"

func TestParseWorkload(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want WorkloadKind
	}{
		{"", WorkloadValueSweep},
		{"value-sweep", WorkloadValueSweep},
		{"  Rename ", WorkloadRename},
		{"DELETE", WorkloadDelete},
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
