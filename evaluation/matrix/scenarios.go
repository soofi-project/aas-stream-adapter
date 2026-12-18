package matrix

import "fmt"

func noEvent() ExpectedEvent {
	return ExpectedEvent{Present: false, Match: MatchNone, Granularity: GranularityNone}
}

func eventAt(match MatchKind, granularity Granularity) ExpectedEvent {
	return ExpectedEvent{
		Present:     true,
		Match:       match,
		Granularity: granularity,
		MinCount:    1,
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

// Scenarios is the S1-S9 change-scenario catalogue. Each scenario carries its
// own rationale in the Description field below.
//
// The Registrations table encodes the expected bridge semantics per
// registration level (R1-R5) for the change perspective against a backend that
// diffs at the shape the scenario describes — effectively the MongoDB
// baseline. It is the canonical statement of each scenario's *shape*: the
// Seed/Mutate pair is what every cell executes, and the per-level expectations
// are what the unit tests and scenario-table guards pin.
//
// The integration cells do NOT assert straight against this table. Backends
// settle granularity and presence empirically — e.g. the PostgreSQL cells
// emitted on S7 (NoOpWrite) until the replica compared content, where this catalogue predicts silence —
// so each cell
// carries its own expectation table (adapterMongoExpectations,
// adapterPostgresExpectations, bridgeMongoExpectations,
// bridgePostgresExpectations, bridgeObservableExpectations) and documents
// exactly where and why it diverges from the catalogue. The divergence is the
// measurement; the catalogue is what it is measured against.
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
			eventAt(MatchExact, GranularityNative),
			noEvent(),
			noEvent(),
			eventAt(MatchAncestor, GranularityNative),
			noEvent(),
		),
	},
	{
		ID:          "S2",
		Name:        "ChildOfContainerChange",
		Description: "Patch a leaf inside an SMC; the change is reported at the leaf itself (Container.Prop1), so R2 matches exactly and its ancestors R3 and R4 match as ancestors.",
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
			eventAt(MatchExact, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			noEvent(),
		),
	},
	{
		ID:          "S3",
		Name:        "ContainerReplace",
		Description: "PUT whole SMC with Prop1 changed and Prop2 added; reported at the children that changed (Prop1 updated, Prop2 created), not at the container, whose own attributes stay the same.",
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
			eventAt(MatchExact, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			noEvent(),
		),
	},
	{
		ID:          "S4",
		Name:        "ElementCreate",
		Description: "POST new child NewProp under Container; reported as a create at Container.NewProp, so the observer of the sibling Prop1 (R2) does not fire.",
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
			eventAt(MatchExact, GranularityNative),
			noEvent(),
			eventAt(MatchAncestor, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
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
		Description: "DELETE the child Prop1 of Container; reported as a delete at Container.Prop1, the surviving container gets no event of its own.",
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
			eventAt(MatchExact, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			eventAt(MatchAncestor, GranularityNative),
			noEvent(),
		),
	},
	{
		ID:          "S7",
		Name:        "NoOpWrite",
		Description: "PUT identical value back. Expect NO event, but MongoDB's pre-image diff is document-shape based and may still fire — flag this per-backend caveat rather than asserting blindly; the MongoDB cells must treat this as a soft expectation.",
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
			noEvent(),
			noEvent(),
			noEvent(),
			noEvent(),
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
			return api.CreateSubmodel(map[string]any{
				"modelType": "Submodel",
				"id":        ids.SubmodelID,
				"idShort":   "S8SubmodelRenamed",
				"submodelElements": []map[string]any{
					{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": "unchanged"},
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
			noEvent(),
			noEvent(),
			noEvent(),
			noEvent(),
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
