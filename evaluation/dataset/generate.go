package dataset

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math/rand"
	"strings"
)

// Defaults calibrated against the ~39.5k-shell reference dataset; see the
// package doc for the measurement.
const (
	// DefaultSubmodelsPerShell is the reference dataset's median.
	DefaultSubmodelsPerShell = 6
	// DefaultElementsPerSubmodel is the reference dataset's median count of
	// top-level submodel elements.
	DefaultElementsPerSubmodel = 3
	// DefaultTargetSubmodelBytes is the reference dataset's median serialised
	// submodel size (compact JSON).
	DefaultTargetSubmodelBytes = 8800
)

// PayloadContainer is the idShort of the SubmodelElementCollection holding the
// filler elements that grow a submodel to its target size. Nesting them keeps
// them out of writepath.DiscoverWorkingSet, which only looks at top-level
// Properties — so document size and working-set size stay independent knobs.
// It is exported so the ordering harness can place its probe *inside* this
// container: the commit-to-broker size axis wants to change an element whose
// document-spanning read cost scales with the whole submodel.
const PayloadContainer = "Payload"

// renderableValueTypes are the Property value types the write-path load
// generator can render fresh values for (writepath.renderable). Top-level
// Properties must use these, otherwise they are not discovered as PATCH
// targets.
var renderableValueTypes = []string{"xs:double", "xs:int", "xs:string", "xs:boolean", "xs:long"}

// Params describes the dataset to generate. The zero value is not usable —
// call Normalize (or Validate) first.
type Params struct {
	// Shells is the number of AAS shells to generate.
	Shells int
	// SubmodelsPerShell is the number of submodels attached to each shell.
	SubmodelsPerShell int
	// ElementsPerSubmodel is the number of top-level Property elements per
	// submodel. These are the PATCH targets the sweep discovers.
	ElementsPerSubmodel int
	// TargetSubmodelBytes is the target compact-JSON size of one submodel.
	// Filler elements are nested under the Payload container until the
	// submodel reaches it.
	TargetSubmodelBytes int
	// Seed makes generation reproducible. Same Params, same bytes.
	Seed int64
	// IDPrefix namespaces the generated identifiers so a synthetic dataset
	// never collides with a real one.
	IDPrefix string
}

// DefaultParams returns Params calibrated to the reference dataset, for the
// given shell count and seed.
func DefaultParams(shells int, seed int64) Params {
	return Params{
		Shells:              shells,
		SubmodelsPerShell:   DefaultSubmodelsPerShell,
		ElementsPerSubmodel: DefaultElementsPerSubmodel,
		TargetSubmodelBytes: DefaultTargetSubmodelBytes,
		Seed:                seed,
		IDPrefix:            "urn:synthetic:writepath",
	}
}

// Normalize fills unset fields with their defaults and returns the result.
func (p Params) Normalize() Params {
	if p.SubmodelsPerShell <= 0 {
		p.SubmodelsPerShell = DefaultSubmodelsPerShell
	}
	if p.ElementsPerSubmodel <= 0 {
		p.ElementsPerSubmodel = DefaultElementsPerSubmodel
	}
	if p.TargetSubmodelBytes <= 0 {
		p.TargetSubmodelBytes = DefaultTargetSubmodelBytes
	}
	if p.IDPrefix == "" {
		p.IDPrefix = "urn:synthetic:writepath"
	}
	return p
}

// Validate reports why p cannot be generated from, or nil.
func (p Params) Validate() error {
	if p.Shells <= 0 {
		return fmt.Errorf("dataset: Shells=%d: must be >= 1", p.Shells)
	}
	if p.SubmodelsPerShell <= 0 {
		return fmt.Errorf("dataset: SubmodelsPerShell=%d: must be >= 1", p.SubmodelsPerShell)
	}
	if p.ElementsPerSubmodel <= 0 {
		return fmt.Errorf("dataset: ElementsPerSubmodel=%d: must be >= 1 (the sweep needs top-level Property targets)", p.ElementsPerSubmodel)
	}
	if p.TargetSubmodelBytes <= 0 {
		return fmt.Errorf("dataset: TargetSubmodelBytes=%d: must be >= 1", p.TargetSubmodelBytes)
	}
	// growPayload re-serialises the submodel once per filler element, so the
	// cost of reaching the target is quadratic in it. The bound is far above
	// the reference dataset's p99 submodel (56,864 B) and exists so a mistyped
	// DATASET_TARGET_SUBMODEL_BYTES fails immediately instead of turning a
	// seeding run into hours of JSON marshalling.
	if p.TargetSubmodelBytes > maxTargetSubmodelBytes {
		return fmt.Errorf("dataset: TargetSubmodelBytes=%d: must be <= %d", p.TargetSubmodelBytes, maxTargetSubmodelBytes)
	}
	return nil
}

// maxTargetSubmodelBytes bounds the size-targeting loop. See Validate.
const maxTargetSubmodelBytes = 1 << 20

// Bundle is one generated shell together with the submodels it references.
type Bundle struct {
	Shell     map[string]any
	Submodels []map[string]any
}

// derive returns a PRNG seeded from the run seed and the given indices, so
// generation is a pure function of (Params, indices) and independent of
// iteration order or worker count.
func derive(seed int64, parts ...int) *rand.Rand {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d", seed)
	for _, part := range parts {
		fmt.Fprintf(h, ":%d", part)
	}
	return rand.New(rand.NewSource(int64(h.Sum64())))
}

// ShellID returns the identifier of the shellIdx-th shell (0-based).
func (p Params) ShellID(shellIdx int) string {
	return fmt.Sprintf("%s:shell:%06d", p.IDPrefix, shellIdx)
}

// SubmodelID returns the identifier of the smIdx-th submodel of the
// shellIdx-th shell (both 0-based).
func (p Params) SubmodelID(shellIdx, smIdx int) string {
	return fmt.Sprintf("%s:submodel:%06d:%02d", p.IDPrefix, shellIdx, smIdx)
}

// GenerateBundle builds the shellIdx-th shell and its submodels. It is
// deterministic: the same Params and index always yield the same bytes.
func GenerateBundle(p Params, shellIdx int) Bundle {
	p = p.Normalize()
	submodels := make([]map[string]any, 0, p.SubmodelsPerShell)
	refs := make([]map[string]any, 0, p.SubmodelsPerShell)
	for smIdx := range p.SubmodelsPerShell {
		sm := generateSubmodel(p, shellIdx, smIdx)
		submodels = append(submodels, sm)
		refs = append(refs, modelRef("Submodel", p.SubmodelID(shellIdx, smIdx)))
	}
	shell := map[string]any{
		"modelType": "AssetAdministrationShell",
		"id":        p.ShellID(shellIdx),
		"idShort":   fmt.Sprintf("SyntheticShell_%06d", shellIdx),
		"assetInformation": map[string]any{
			"assetKind":     "Instance",
			"globalAssetId": fmt.Sprintf("%s:asset:%06d", p.IDPrefix, shellIdx),
		},
		"submodels": refs,
	}
	return Bundle{Shell: shell, Submodels: submodels}
}

func modelRef(keyType, value string) map[string]any {
	return map[string]any{
		"type": "ModelReference",
		"keys": []map[string]any{{"type": keyType, "value": value}},
	}
}

// generateSubmodel builds one submodel: ElementsPerSubmodel top-level
// Properties with renderable value types, then a Payload container grown with
// filler Properties until the serialised submodel reaches
// TargetSubmodelBytes.
func generateSubmodel(p Params, shellIdx, smIdx int) map[string]any {
	rng := derive(p.Seed, shellIdx, smIdx)

	elements := make([]map[string]any, 0, p.ElementsPerSubmodel+1)
	for i := range p.ElementsPerSubmodel {
		valueType := renderableValueTypes[i%len(renderableValueTypes)]
		elements = append(elements, map[string]any{
			"modelType": "Property",
			"idShort":   fmt.Sprintf("Signal_%02d", i),
			"valueType": valueType,
			"value":     initialValue(valueType, rng),
		})
	}

	sm := map[string]any{
		"modelType":        "Submodel",
		"id":               p.SubmodelID(shellIdx, smIdx),
		"idShort":          fmt.Sprintf("SyntheticSubmodel_%02d", smIdx),
		"kind":             "Instance",
		"submodelElements": elements,
	}

	filler := growPayload(sm, elements, p.TargetSubmodelBytes, rng)
	if len(filler) > 0 {
		sm["submodelElements"] = append(elements, map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   PayloadContainer,
			"value":     filler,
		})
	}
	return sm
}

// growPayload returns the filler elements needed to bring sm up to
// targetBytes, or nil if it is already at or above it. It measures after each
// element rather than estimating, so the target holds regardless of how wide
// the generated values happen to be.
func growPayload(sm map[string]any, elements []map[string]any, targetBytes int, rng *rand.Rand) []map[string]any {
	if serialisedLen(sm) >= targetBytes {
		return nil
	}
	var filler []map[string]any
	// The container itself costs bytes, so measure against a submodel that
	// already carries it.
	container := map[string]any{
		"modelType": "SubmodelElementCollection",
		"idShort":   PayloadContainer,
		"value":     filler,
	}
	probe := make(map[string]any, len(sm))
	for k, v := range sm {
		probe[k] = v
	}
	for i := 0; ; i++ {
		filler = append(filler, map[string]any{
			"modelType": "Property",
			"idShort":   fmt.Sprintf("Filler_%04d", i),
			"valueType": "xs:string",
			"value":     fillerValue(rng),
		})
		container["value"] = filler
		probe["submodelElements"] = append(append([]map[string]any{}, elements...), container)
		if serialisedLen(probe) >= targetBytes {
			return filler
		}
	}
}

func serialisedLen(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		// The generated maps hold only JSON-native types, so this cannot
		// happen; treat it as "already big enough" rather than panicking in
		// a sizing loop.
		return 1 << 30
	}
	return len(b)
}

// fillerAlphabet is restricted to ASCII so one rune is one JSON byte and the
// size targeting stays exact.
const fillerAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

// fillerValueLen is the width of one filler Property's value. 64 bytes keeps
// the sizing loop's granularity fine relative to the ~8.8 kB default target
// while staying in the range of a plausible descriptive string.
const fillerValueLen = 64

func fillerValue(rng *rand.Rand) string {
	var sb strings.Builder
	sb.Grow(fillerValueLen)
	for range fillerValueLen {
		sb.WriteByte(fillerAlphabet[rng.Intn(len(fillerAlphabet))])
	}
	return sb.String()
}

// initialValue renders a Property's seed value as the AAS API expects it: a
// string in all cases, lexically valid for valueType.
func initialValue(valueType string, rng *rand.Rand) string {
	switch valueType {
	case "xs:int", "xs:long":
		return fmt.Sprintf("%d", rng.Intn(1000))
	case "xs:double":
		return fmt.Sprintf("%.3f", rng.Float64()*100)
	case "xs:boolean":
		if rng.Intn(2) == 0 {
			return "false"
		}
		return "true"
	default:
		return fmt.Sprintf("value-%d", rng.Intn(1000))
	}
}
