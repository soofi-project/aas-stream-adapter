package writepath

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// pagedSubmodelServer serves GET /submodels with cursor-based paging over the
// given submodels, mirroring the AAS Part 2 paged-result envelope both BaSyx
// runtimes produce.
func pagedSubmodelServer(t *testing.T, submodels []map[string]any) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/submodels" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		limit := 100
		fmt.Sscanf(r.URL.Query().Get("limit"), "%d", &limit)
		start := 0
		fmt.Sscanf(r.URL.Query().Get("cursor"), "%d", &start)
		end := min(start+limit, len(submodels))
		cursor := ""
		if end < len(submodels) {
			cursor = fmt.Sprintf("%d", end)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"paging_metadata": map[string]any{"cursor": cursor},
			"result":          submodels[start:end],
		})
	}))
}

func prop(idShort, valueType string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": valueType, "value": "0"}
}

func TestDiscoverWorkingSet_TopLevelPropertiesOnly(t *testing.T) {
	submodels := []map[string]any{
		{
			"id": "sm-1",
			"submodelElements": []any{
				prop("BatteryLevel", "xs:double"),
				map[string]any{"modelType": "SubmodelElementCollection", "idShort": "Container", "value": []any{
					prop("Nested", "xs:int"),
				}},
				map[string]any{"modelType": "File", "idShort": "Manual"},
				prop("Speed", "xs:int"),
			},
		},
	}
	srv := pagedSubmodelServer(t, submodels)
	defer srv.Close()

	targets, err := DiscoverWorkingSet(matrix.NewBasyxAPI(srv.URL), 10)
	if err != nil {
		t.Fatalf("DiscoverWorkingSet: %v", err)
	}
	want := []Target{
		{SubmodelID: "sm-1", ElementPath: "BatteryLevel", ValueType: "xs:double"},
		{SubmodelID: "sm-1", ElementPath: "Speed", ValueType: "xs:int"},
	}
	if len(targets) != len(want) {
		t.Fatalf("targets = %+v, want %+v", targets, want)
	}
	for i := range want {
		if targets[i] != want[i] {
			t.Errorf("targets[%d] = %+v, want %+v", i, targets[i], want[i])
		}
	}
}

func TestDiscoverWorkingSet_StopsWhenFull(t *testing.T) {
	submodels := []map[string]any{
		{"id": "sm-1", "submodelElements": []any{prop("A", "xs:int"), prop("B", "xs:int")}},
		{"id": "sm-2", "submodelElements": []any{prop("C", "xs:int")}},
	}
	srv := pagedSubmodelServer(t, submodels)
	defer srv.Close()

	targets, err := DiscoverWorkingSet(matrix.NewBasyxAPI(srv.URL), 2)
	if err != nil {
		t.Fatalf("DiscoverWorkingSet: %v", err)
	}
	if len(targets) != 2 {
		t.Fatalf("len(targets) = %d, want 2 (working set full)", len(targets))
	}
}

func TestDiscoverWorkingSet_PagesThroughCursor(t *testing.T) {
	// More submodels than one page, target only on a later page.
	var submodels []map[string]any
	for i := 0; i < 150; i++ {
		submodels = append(submodels, map[string]any{
			"id":               fmt.Sprintf("empty-%d", i),
			"submodelElements": []any{},
		})
	}
	submodels = append(submodels, map[string]any{
		"id":               "sm-last",
		"submodelElements": []any{prop("OnLastPage", "xs:string")},
	})
	srv := pagedSubmodelServer(t, submodels)
	defer srv.Close()

	targets, err := DiscoverWorkingSet(matrix.NewBasyxAPI(srv.URL), 5)
	if err != nil {
		t.Fatalf("DiscoverWorkingSet: %v", err)
	}
	if len(targets) != 1 || targets[0].SubmodelID != "sm-last" {
		t.Fatalf("targets = %+v, want the single property on the last page", targets)
	}
}

func TestDiscoverWorkingSet_SkipsUnrenderableValueTypes(t *testing.T) {
	// A Property whose valueType the generator cannot render lexically
	// (e.g. xs:dateTime) must not enter the working set: it would abort a
	// cell mid-run of an expensive arm with an invalid-$value error.
	submodels := []map[string]any{
		{"id": "sm-1", "submodelElements": []any{
			prop("LastService", "xs:dateTime"),
			prop("Speed", "xs:int"),
			prop("Manual", "xs:anyURI"),
		}},
	}
	srv := pagedSubmodelServer(t, submodels)
	defer srv.Close()

	targets, err := DiscoverWorkingSet(matrix.NewBasyxAPI(srv.URL), 10)
	if err != nil {
		t.Fatalf("DiscoverWorkingSet: %v", err)
	}
	if len(targets) != 1 || targets[0].ElementPath != "Speed" {
		t.Fatalf("targets = %+v, want only the xs:int Property", targets)
	}
}

func TestDiscoverWorkingSet_NoTargetsIsError(t *testing.T) {
	srv := pagedSubmodelServer(t, []map[string]any{
		{"id": "sm-1", "submodelElements": []any{}},
	})
	defer srv.Close()

	if _, err := DiscoverWorkingSet(matrix.NewBasyxAPI(srv.URL), 5); err == nil {
		t.Fatal("DiscoverWorkingSet: want error when no PATCH targets exist, got nil")
	}
}
