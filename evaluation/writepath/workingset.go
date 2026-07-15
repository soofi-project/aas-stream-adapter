package writepath

import "fmt"

// Target is one PATCH target discovered from the live repository: a
// top-level Property element addressed by submodel id and idShort path.
type Target struct {
	SubmodelID  string
	ElementPath string
	ValueType   string
}

// submodelLister is the slice of matrix.BasyxAPI the discovery needs.
type submodelLister interface {
	ListSubmodels(limit int, cursor string) ([]map[string]any, string, error)
}

// discoveryPageSize is the /submodels page size used during discovery.
const discoveryPageSize = 100

// DiscoverWorkingSet pages through GET /submodels on the live repository and
// collects up to size PATCH targets: top-level Property elements whose
// valueType the load generator can render type-correct values for (others
// are skipped — see renderable). Discovering at runtime keeps the harness
// backend- and dataset-neutral.
func DiscoverWorkingSet(api submodelLister, size int) ([]Target, error) {
	var targets []Target
	cursor := ""
	for {
		page, next, err := api.ListSubmodels(discoveryPageSize, cursor)
		if err != nil {
			return nil, fmt.Errorf("writepath: discover working set: %w", err)
		}
		for _, sm := range page {
			id, _ := sm["id"].(string)
			if id == "" {
				continue
			}
			elements, _ := sm["submodelElements"].([]any)
			for _, el := range elements {
				m, ok := el.(map[string]any)
				if !ok || m["modelType"] != "Property" {
					continue
				}
				idShort, _ := m["idShort"].(string)
				if idShort == "" {
					continue
				}
				valueType, _ := m["valueType"].(string)
				if !renderable(valueType) {
					continue
				}
				targets = append(targets, Target{SubmodelID: id, ElementPath: idShort, ValueType: valueType})
				if len(targets) == size {
					return targets, nil
				}
			}
		}
		if next == "" || len(page) == 0 {
			break
		}
		cursor = next
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("writepath: discover working set: no top-level Property elements found in the repository")
	}
	return targets, nil
}
