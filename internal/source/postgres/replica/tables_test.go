package replica

import (
	"slices"
	"testing"
)

func TestExcluded(t *testing.T) {
	cases := map[string]bool{
		// BaSyx' replica-owned system tables.
		"basyxsystem":          true,
		"history_guard_config": true,
		// History mode.
		"submodel_history":            true,
		"submodel_history_payload":    true,
		"concept_description_history": true,
		"descriptor_history_payload":  true,
		"history_evidence_artifacts":  true,
		"history_evidence_manifests":  true,
		// Registry.
		"descriptor":              true,
		"descriptor_payload":      true,
		"aas_descriptor":          true,
		"aas_descriptor_endpoint": true,
		"submodel_descriptor_semantic_id_reference_key": true,
		"company_descriptor_name_option":                true,
		// BaSyx' service state (schema v1.1.8 to v1.2.3).
		"event_outbox":                        true,
		"feed_events":                         true,
		"resource_revision":                   true,
		"async_job":                           true,
		"aasx_async_upload":                   true,
		"binary_content":                      true,
		"binary_evidence_receipt":             true,
		"binary_reference_evidence_artifacts": true,
		"mutation_evidence_state":             true,
		"mutation_evidence_artifacts":         true,
		"rebac_grant":                         true,
		"rebac_audit_event":                   true,
		// Not content, but they reference published tables by foreign key,
		// which the seed's TRUNCATE requires to be truncated with them.
		"file_binary_reference":      false,
		"thumbnail_binary_reference": false,
		// Content that only looks similar.
		"file_element":           false,
		"thumbnail_file_element": false,
		"aasx_package":           false,
		"submodel_supplemental_semantic_id_reference": false,
		// The replica's own bookkeeping.
		"adapter_outbox":        true,
		"adapter_replica_state": true,
		// Content.
		"submodel":                     false,
		"submodel_element":             false,
		"property_element":             false,
		"property_element_payload":     false,
		"multilanguage_property_value": false,
		"aas":                          false,
		"aas_identifier":               false,
		"asset_information":            false,
		"specific_asset_id":            false,
		"concept_description":          false,
		"basic_event_element":          false,
	}
	for table, want := range cases {
		if got := Excluded(table); got != want {
			t.Errorf("Excluded(%q) = %v, want %v", table, got, want)
		}
	}
}

func TestKeepIndex(t *testing.T) {
	cases := []struct {
		table, method string
		cols          []string
		want          bool
	}{
		{"submodel_element", "btree", []string{"parent_sme_id", "position"}, true},
		{"submodel_element", "btree", []string{"root_sme_id"}, true},
		{"submodel_element", "gin", []string{"idshort_path"}, false},
		{"submodel_element", "btree", []string{"submodel_id", "depth"}, false},
		{"submodel", "btree", []string{"submodel_identifier"}, true},
		{"submodel", "btree", []string{"id_short"}, false},
		{"aas", "btree", []string{"administration_created_at"}, false},
		{"submodel_semantic_id_reference_key", "btree", []string{"reference_id"}, true},
		{"submodel_semantic_id_reference_key", "btree", []string{"reference_id", "value"}, false},
		{"submodel_element_semantic_id_reference_payload", "btree", []string{"reference_id"}, true},
		{"aas_submodel_reference", "btree", []string{"aas_id"}, true},
		{"specific_asset_id", "btree", []string{"asset_information_id"}, true},
		{"specific_asset_id", "btree", []string{"descriptor_id"}, false},
		{"specific_asset_id_supplemental_semantic_id_reference", "btree", []string{"specific_asset_id_id"}, true},
		{"submodel_element", "btree", nil, false},
	}
	for _, c := range cases {
		if got := keepIndex(c.table, c.method, c.cols); got != c.want {
			t.Errorf("keepIndex(%s, %s, %v) = %v, want %v", c.table, c.method, c.cols, got, c.want)
		}
	}
}

// A unique constraint that was the read path's only index becomes a plain
// index; one that a kept index already serves, or that is off the read
// path, does not.
func TestUniqueReplacements(t *testing.T) {
	con := func(name, table string, cols ...string) uniqueCon {
		return uniqueCon{name: name, tableCols: tableCols{table: table, cols: cols}}
	}
	dropped := []uniqueCon{
		con("aas_submodel_reference_key_reference_id_position_key", "aas_submodel_reference_key", "reference_id", "position"),
		con("aas_submodel_reference_payload_reference_id_key", "aas_submodel_reference_payload", "reference_id"),
		con("submodel_semantic_id_reference_key_reference_id_position_key", "submodel_semantic_id_reference_key", "reference_id", "position"),
		con("submodel_submodel_identifier_key", "submodel", "submodel_identifier"),
		con("submodel_element_sibling_key", "submodel_element", "parent_sme_id", "idshort"),
		con("aas_submodel_reference_key_value_key", "aas_submodel_reference_key", "value"),
	}
	kept := []tableCols{
		{table: "submodel_semantic_id_reference_key", cols: []string{"reference_id"}},
	}
	var got []string
	for _, r := range uniqueReplacements(dropped, kept) {
		got = append(got, r.name)
	}
	want := []string{
		"aas_submodel_reference_key_reference_id_position_key",
		"aas_submodel_reference_payload_reference_id_key",
		"submodel_submodel_identifier_key",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("uniqueReplacements = %v, want %v", got, want)
	}
	def := dropped[0].definition()
	wantDef := `CREATE INDEX "aas_submodel_reference_key_reference_id_position_key" ON public."aas_submodel_reference_key" USING btree ("reference_id", "position")`
	if def != wantDef {
		t.Fatalf("definition = %s, want %s", def, wantDef)
	}
}
