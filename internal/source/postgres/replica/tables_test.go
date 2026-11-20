package replica

import "testing"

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
