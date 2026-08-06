package dataset

import (
	"encoding/json"
	"fmt"
	"os"
)

// Target is one PATCH target of a generated dataset: a top-level Property
// addressed by submodel id and idShort. The JSON field names match
// writepath.Target's wire form, so a file written here can be handed to the
// write-path harness directly.
type Target struct {
	SubmodelID  string `json:"submodel_id"`
	ElementPath string `json:"element_path"`
	ValueType   string `json:"value_type"`
}

// Targets returns count PATCH targets of the generated dataset without
// contacting the repository. Because generation is deterministic, the targets
// are known from Params alone — which is what makes it possible to sweep a
// repository whose listing endpoint cannot be paged (see
// writepath.LoadTargets).
//
// Targets are spread across shells rather than concentrated in the first few,
// so the working set exercises the collection the way a real client would
// rather than hammering documents that share a page.
func Targets(p Params, count int) []Target {
	p = p.Normalize()
	if count <= 0 {
		return nil
	}
	targets := make([]Target, 0, count)
	// Walk element index in the outer loop and shell in the inner one, so the
	// first p.Shells targets land on distinct shells.
	for elemIdx := 0; elemIdx < p.ElementsPerSubmodel && len(targets) < count; elemIdx++ {
		for smIdx := 0; smIdx < p.SubmodelsPerShell && len(targets) < count; smIdx++ {
			for shellIdx := 0; shellIdx < p.Shells && len(targets) < count; shellIdx++ {
				targets = append(targets, Target{
					SubmodelID:  p.SubmodelID(shellIdx, smIdx),
					ElementPath: fmt.Sprintf("Signal_%02d", elemIdx),
					ValueType:   renderableValueTypes[elemIdx%len(renderableValueTypes)],
				})
			}
		}
	}
	return targets
}

// WriteTargets writes count targets of p's dataset to path as JSON.
func WriteTargets(path string, p Params, count int) error {
	targets := Targets(p, count)
	if len(targets) == 0 {
		return fmt.Errorf("dataset: write targets: count=%d yields no targets", count)
	}
	data, err := json.MarshalIndent(targets, "", "  ")
	if err != nil {
		return fmt.Errorf("dataset: marshal targets: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("dataset: write targets %s: %w", path, err)
	}
	return nil
}
