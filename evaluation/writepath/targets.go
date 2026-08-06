package writepath

import (
	"encoding/json"
	"fmt"
	"os"
)

// targetJSON is Target's wire form, so a working set can be handed to the
// harness as a file instead of discovered over the API.
type targetJSON struct {
	SubmodelID  string `json:"submodel_id"`
	ElementPath string `json:"element_path"`
	ValueType   string `json:"value_type"`
}

// MarshalJSON renders the target in its wire form.
func (t Target) MarshalJSON() ([]byte, error) {
	return json.Marshal(targetJSON(t))
}

// UnmarshalJSON reads the wire form back.
func (t *Target) UnmarshalJSON(data []byte) error {
	var w targetJSON
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*t = Target(w)
	return nil
}

// LoadTargets reads a working set from a JSON file, as an alternative to
// DiscoverWorkingSet.
//
// Discovery pages GET /submodels, which BaSyx Java cannot serve at evaluation
// scale. The unfiltered path, CrudSubmodelRepository.getAllSubmodels(
// PaginationInfo), calls findAll() and then materialises the result twice — into
// a List and again into a sorted TreeMap — before PaginationSupport applies the
// limit in memory. At 240,000 submodels even limit=1 pins the heap and never
// returns. This sits in the backend-agnostic layer, so it is not specific to
// MongoDB; the semanticId-filtered overload does push $match/$sort/$limit down
// to the database, so the path that returns everything is the unoptimised one.
// The write path itself is unaffected — addressing a submodel by id is a
// direct lookup — so supplying the targets sidesteps an operation the
// measurement never needed in the first place.
//
// It is also the cleaner measurement: discovery cost is not part of what the
// sweep reports, and a fixed target file makes runs comparable across arms
// rather than depending on whatever order the repository returns.
func LoadTargets(path string, size int) ([]Target, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("writepath: read targets %s: %w", path, err)
	}
	var targets []Target
	if err := json.Unmarshal(data, &targets); err != nil {
		return nil, fmt.Errorf("writepath: parse targets %s: %w", path, err)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("writepath: targets %s: file contains no targets", path)
	}
	for i, t := range targets {
		if t.SubmodelID == "" || t.ElementPath == "" {
			return nil, fmt.Errorf("writepath: targets %s: entry %d has an empty submodel id or element path", path, i)
		}
		if !renderable(t.ValueType) {
			return nil, fmt.Errorf("writepath: targets %s: entry %d has valueType %q, which the load generator cannot render values for",
				path, i, t.ValueType)
		}
	}
	if size > 0 && len(targets) > size {
		targets = targets[:size]
	}
	return targets, nil
}
