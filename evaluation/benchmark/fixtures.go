// Representative AAS object fixtures for the encoding benchmark.
//
// Three sizes are exposed, matching the task brief: a small Property,
// a medium Submodel with a handful of SubmodelElements, and a large Submodel
// with many SubmodelElements. Sizes are parameterisable so the results can also
// show a curve across element counts.
//
// The fixtures are synthetic but shape-realistic: they mirror the structure
// and key overlap of the MiR100 Nameplate submodel used elsewhere in the
// repo (deploy/compose/aasx/), so the byte numbers are representative of real
// BaSyx-produced AAS objects without depending on the aas-go-sdk at benchmark
// time. The encoder marshals Payload via encoding/json exactly as the adapter
// does, so the wire bytes match what a real adapter instance would publish
// for an equivalent change.

package benchmark

import (
	"fmt"
	"time"
)

// FixtureSize names a representative payload size tier.
type FixtureSize string

const (
	SizeSmall  FixtureSize = "small"  // a single Property
	SizeMedium FixtureSize = "medium" // a Submodel with ~10 SubmodelElements
	SizeLarge  FixtureSize = "large"  // a Submodel with ~100 SubmodelElements
)

// default element counts per tier; overridable for sweeps via buildTag-style
// fixtures (see SubmodelFixture).
const (
	smallElements  = 0 // small is a Property, not a Submodel
	mediumElements = 10
	largeElements  = 100
)

// Fixture is one named payload body plus the envelope fields it would carry
// on the wire. The Body becomes the IDTAEventPayload.Payload field.
type Fixture struct {
	Name string
	Size FixtureSize
	Body map[string]any // the affected AAS object (Property / Submodel / ...)
}

// Envelope wraps a fixture body into a realistic IDTAEventPayload as the
// passthrough adapter emits it: the change type in changeType, no
// sourceSemanticId (no BasicEventElement is involved), an observable
// reference with one key per level and the body's concrete type, the body's
// own semanticId as observableSemanticId, the per-commit correlation
// identifier (formatted like a MongoDB clusterTime commitID), and a fixed
// timestamp. The resulting Payload is what gets encoded/decoded by the
// benchmark loops.
func (f Fixture) Envelope() Payload {
	var semID map[string]any
	if m, ok := f.Body["semanticId"].(map[string]any); ok {
		semID = m
	}
	return Payload{
		ChangeType:           "https://fai2.cos.dfki.de/aas/ChangeType/Created",
		ObservableReference:  observableReferenceFor(f.Body),
		ObservableSemanticID: semID,
		Topic:                "aas.events.submodel",
		CommitID:             "1700000000_1",
		Timestamp:            time.Unix(1700000000, 0).UTC(),
		Payload:              f.Body,
	}
}

// benchSubmodelID is the submodel a non-submodel fixture body lives in.
const benchSubmodelID = "urn:submodel:bench:1"

// observableReferenceFor addresses a fixture body the way the adapter does: a
// submodel by its id alone, a top-level element by the submodel key plus one
// key typed with the element's modelType.
func observableReferenceFor(body map[string]any) map[string]any {
	keys := []any{map[string]any{"type": "Submodel", "value": benchSubmodelID}}
	if mt, _ := body["modelType"].(string); mt == "Submodel" {
		if id, _ := body["id"].(string); id != "" {
			keys = []any{map[string]any{"type": "Submodel", "value": id}}
		}
	} else if idShort, _ := body["idShort"].(string); idShort != "" && mt != "" {
		keys = append(keys, map[string]any{"type": mt, "value": idShort})
	}
	return map[string]any{"type": "ModelReference", "keys": keys}
}

// AllFixtures returns the three size tiers with their default element counts.
// The slice is iterated by the benchmarks and the comparison runner.
func AllFixtures() []Fixture {
	return []Fixture{
		{Name: "small-property", Size: SizeSmall, Body: PropertyFixture("Prop1")},
		{Name: "medium-submodel", Size: SizeMedium, Body: SubmodelFixture(mediumElements)},
		{Name: "large-submodel", Size: SizeLarge, Body: SubmodelFixture(largeElements)},
	}
}

// PropertyFixture returns a single AAS Property as it would appear in a
// SmeCreated/SmeUpdated payload: modelType, idShort, semanticId, valueType,
// value. This is the smallest realistic change payload.
func PropertyFixture(idShort string) map[string]any {
	return map[string]any{
		"modelType": "Property",
		"idShort":   idShort,
		"semanticId": map[string]any{
			"type": "ExternalReference",
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "https://example.com/props/" + idShort},
			},
		},
		"valueType": "xs:string",
		"value":     "initial-value",
	}
}

// SubmodelFixture returns a Submodel with n SubmodelElements: a mix of
// Properties (numeric and string) and one SubmodelElementCollection at the
// front, mirroring the shape of a real Nameplate/operational-data submodel.
// n <= 0 yields a Submodel with no submodelElements (still useful as a
// degenerate size point).
func SubmodelFixture(n int) map[string]any {
	elements := make([]any, 0, n)
	if n > 0 {
		// Lead with an SMC containing a couple of Properties — a common
		// Nameplate pattern (Manufacturer, ProductLabel).
		elements = append(elements, map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   "Manufacturer",
			"semanticId": map[string]any{
				"type": "ExternalReference",
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": "0173-1#02-AAW678#001"},
				},
			},
			"value": []any{
				map[string]any{
					"modelType":  "Property",
					"idShort":    "Name",
					"valueType":  "xs:string",
					"value":      "Acme Robotics",
					"semanticId": ref("GlobalReference", "0173-1#02-AAO677#001"),
				},
				map[string]any{
					"modelType":  "Property",
					"idShort":    "Website",
					"valueType":  "xs:string",
					"value":      "https://example.com",
					"semanticId": ref("GlobalReference", "0173-1#02-AAO677#002"),
				},
			},
		})
	}
	// Fill the remaining slots with Properties whose value scales with the
	// index so JSON doesn't collapse them via dedup (encoding/json doesn't,
	// but this keeps the bodies lexically distinct and hence realistically
	// compressible too).
	for i := 1; i < n; i++ {
		elements = append(elements, map[string]any{
			"modelType":  "Property",
			"idShort":    fmt.Sprintf("Property_%03d", i),
			"semanticId": ref("GlobalReference", fmt.Sprintf("https://example.com/props/p%03d", i)),
			"valueType":  "xs:double",
			"value":      float64(i) * 1.5,
		})
	}
	return map[string]any{
		"modelType": "Submodel",
		"id":        "urn:submodel:bench:1",
		"idShort":   "BenchSubmodel",
		"kind":      "Instance",
		"semanticId": map[string]any{
			"type": "ExternalReference",
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/idta/nameplate/3/0/Nameplate"},
			},
		},
		"administration": map[string]any{
			"version":    "1",
			"revision":   "0",
			"templateId": "https://admin-shell.io/idta-02006-3-0",
		},
		"description": []any{
			map[string]any{"language": "en", "text": "Benchmark fixture submodel"},
		},
		"submodelElements": elements,
	}
}

// ref is a shorthand for building a one-key AAS Reference map.
func ref(keyType, value string) map[string]any {
	return map[string]any{
		"type": "ExternalReference",
		"keys": []any{
			map[string]any{"type": keyType, "value": value},
		},
	}
}
