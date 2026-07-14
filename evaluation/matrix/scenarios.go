package matrix

import "fmt"

func noEvent() ExpectedEvent {
	return ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone}
}

func eventAt(match MatchKind, granularity Granularity, requiresPrior bool) ExpectedEvent {
	return ExpectedEvent{
		Present:                   true,
		Match:                     match,
		Granularity:               granularity,
		MinCount:                  1,
		AbsenceRequiresPriorEvent: requiresPrior,
	}
}

func regs(r1, r2, r3, r4, r5 ExpectedEvent) []RegistrationExpectation {
	return []RegistrationExpectation{
		{Level: R1ExactElement, Expected: r1},
		{Level: R2DeepPath, Expected: r2},
		{Level: R3ParentContainer, Expected: r3},
		{Level: R4WholeSubmodel, Expected: r4},
		{Level: R5Unregistered, Expected: r5},
	}
}

// Scenarios is the S1-S9 change-scenario catalogue. See
// docs/superpowers/specs/2026-07-14-matrix-integration-tests-design.md §3-§5
// for the full rationale behind each scenario and its expected-outcome row.
var Scenarios = []MatrixScenario{
	{
		ID:          "S1",
		Name:        "ElementValueChange",
		Description: "PATCH $value on a leaf Property; diff granularity is the leaf's own idShort.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S1Submodel",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "before"},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PatchElementValue(ids.SubmodelID, "after", "Prop1")
		},
		Registrations: regs(
			eventAt(MatchExact, GranularityNative, false),
			noEvent(),
			noEvent(),
			eventAt(MatchAncestor, GranularityNative, false),
			noEvent(),
		),
	},
	{
		ID:          "S2",
		Name:        "ChildOfContainerChange",
		Description: "Patch a leaf inside an SMC; diff granularity is the container's idShort (flagship descendant-match case, #104).",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S2Submodel",
				"submodelElements": []map[string]any{
					{
						"modelType": "SubmodelElementCollection",
						"idShort":   "Container",
						"value": []map[string]any{
							{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "before"},
						},
					},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PatchElementValue(ids.SubmodelID, "after", "Container", "Prop1")
		},
		Registrations: regs(
			noEvent(),
			eventAt(MatchDescendant, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			noEvent(),
		),
	},
	{
		ID:          "S3",
		Name:        "ContainerReplace",
		Description: "PUT whole SMC; the container itself changed, so ancestor==exact for R3, no descendant subtlety.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S3Submodel",
				"submodelElements": []map[string]any{
					{
						"modelType": "SubmodelElementCollection",
						"idShort":   "Container",
						"value": []map[string]any{
							{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "before"},
						},
					},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PutElement(ids.SubmodelID, map[string]any{
				"modelType": "SubmodelElementCollection",
				"idShort":   "Container",
				"value": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "after"},
					{"modelType": "Property", "idShort": "Prop2", "valueType": "xs:string", "value": "new"},
				},
			}, "Container")
		},
		Registrations: regs(
			noEvent(),
			eventAt(MatchDescendant, GranularityContainer, false),
			eventAt(MatchExact, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			noEvent(),
		),
	},
	{
		ID:          "S4",
		Name:        "ElementCreate",
		Description: "POST new child under container/submodel. Diff granularity (leaf vs parent container) is backend-dependent — see spec §9 open questions; #108-#111 settle this empirically per backend.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S4Submodel",
				"submodelElements": []map[string]any{
					{
						"modelType": "SubmodelElementCollection",
						"idShort":   "Container",
						"value":     []map[string]any{},
					},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateElement(ids.SubmodelID, map[string]any{
				"modelType": "Property", "idShort": "NewProp", "valueType": "xs:string", "value": "created",
			}, "Container")
		},
		Registrations: regs(
			eventAt(MatchExact, GranularityNative, false),
			eventAt(MatchDescendant, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			noEvent(),
		),
	},
	{
		ID:          "S5",
		Name:        "SubmodelCreate",
		Description: "POST whole submodel (positive control). Diff granularity is the bare submodel-id key; used to prime warmup and establish drain baseline.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return nil
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S5Submodel",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "seeded"},
				},
			})
		},
		Registrations: regs(
			noEvent(),
			noEvent(),
			noEvent(),
			noEvent(),
			noEvent(),
		),
	},
	{
		ID:          "S6",
		Name:        "ElementDelete",
		Description: "DELETE a leaf or container child; diff granularity is the top-level idShort of the parent container (same top-level-only limit as update).",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S6Submodel",
				"submodelElements": []map[string]any{
					{
						"modelType": "SubmodelElementCollection",
						"idShort":   "Container",
						"value": []map[string]any{
							{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "to-delete"},
						},
					},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.DeleteElement(ids.SubmodelID, "Container", "Prop1")
		},
		Registrations: regs(
			noEvent(),
			eventAt(MatchDescendant, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			eventAt(MatchAncestor, GranularityContainer, false),
			noEvent(),
		),
	},
	{
		ID:          "S7",
		Name:        "NoOpWrite",
		Description: "PUT identical value back. Expect NO event, but MongoDB's pre-image diff is document-shape based and may still fire — flag this per-backend caveat rather than asserting blindly; #108/#110 (MongoDB) must treat this as a soft expectation.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S7Submodel",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "same"},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PatchElementValue(ids.SubmodelID, "same", "Prop1")
		},
		Registrations: regs(
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			noEvent(),
		),
	},
	{
		ID:          "S8",
		Name:        "NonElementChange",
		Description: "Change a shell/submodel-level attribute (idShort, description, administration); expect NO SmeUpdated event at any registration level — negative-space check for the non-element-changes dimension.",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S8Submodel",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "unchanged"},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PutElement(ids.SubmodelID, map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S8SubmodelRenamed",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "unchanged"},
				},
			})
		},
		Registrations: regs(
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			noEvent(),
		),
	},
	{
		ID:          "S9",
		Name:        "UnregisteredElementChange",
		Description: "Patch a Property with no BasicEventElement anywhere in the submodel; expect NO event. Distinct from R5 (which is 'no registration exists for this specific element' within a submodel that does have other registrations).",
		Seed: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S9Submodel",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "UnwatchedProp", "valueType": "xs:string", "value": "before"},
				},
			})
		},
		Mutate: func(api *BasyxAPI, ids ScenarioIDs) error {
			return api.PatchElementValue(ids.SubmodelID, "after", "UnwatchedProp")
		},
		Registrations: regs(
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone, AbsenceRequiresPriorEvent: true},
			noEvent(),
		),
	},
}

func init() {
	seen := map[string]bool{}
	for _, s := range Scenarios {
		if seen[s.ID] {
			panic(fmt.Sprintf("matrix: duplicate scenario ID %q", s.ID))
		}
		seen[s.ID] = true
	}
}
