package aasref

import "testing"

func TestExtractObservedPath(t *testing.T) {
	cases := []struct {
		name string
		ref  map[string]any
		want string
	}{
		{
			name: "simple property reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "P",
		},
		{
			name: "nested SMC path",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementCollection", "value": "SMC_1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "SMC_1.P",
		},
		{
			name: "SubmodelElementList with index",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "Property", "value": "0"},
				},
			},
			want: "SML_1[0]",
		},
		{
			name: "SML then SMC then property",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "SubmodelElementCollection", "value": "0"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "SML_1[0].P",
		},
		{
			name: "Entity with statements",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Entity", "value": "Entity_1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: "Entity_1.P",
		},
		{
			name: "nested SMLs",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "SubmodelElementList", "value": "0"},
					map[string]any{"type": "Property", "value": "1"},
				},
			},
			want: "SML_1[0][1]",
		},
		{
			name: "Entity containing SML",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Entity", "value": "E_Body"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "Property", "value": "0"},
				},
			},
			want: "E_Body.SML_1[0]",
		},
		{
			name: "SML as last key (observe list itself)",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
				},
			},
			want: "SML_1",
		},
		{
			name: "empty keys",
			ref: map[string]any{
				"keys": []any{},
			},
			want: "",
		},
		{
			name: "missing keys field",
			ref:  map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ExtractObservedPath(c.ref)
			if got != c.want {
				t.Errorf("ExtractObservedPath() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestExtractReferenceID(t *testing.T) {
	cases := []struct {
		name string
		ref  map[string]any
		want string
	}{
		{
			name: "global reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": "http://broker.example.com"},
				},
			},
			want: "http://broker.example.com",
		},
		{
			name: "model reference fallback",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				},
			},
			want: "http://example.com/sm/1",
		},
		{
			name: "empty keys",
			ref:  map[string]any{"keys": []any{}},
			want: "",
		},
		{
			name: "missing keys",
			ref:  map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ExtractReferenceID(c.ref)
			if got != c.want {
				t.Errorf("ExtractReferenceID() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestExtractReferenceSemanticID(t *testing.T) {
	ref := map[string]any{
		"referredSemanticId": map[string]any{
			"keys": []any{
				map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/IDTA/12345"},
			},
		},
	}
	got := ExtractReferenceSemanticID(ref)
	want := "https://admin-shell.io/IDTA/12345"
	if got != want {
		t.Errorf("ExtractReferenceSemanticID() = %q, want %q", got, want)
	}
}

func TestExtractSemanticID(t *testing.T) {
	cases := []struct {
		name string
		elem map[string]any
		want string
	}{
		{
			name: "semanticId present",
			elem: map[string]any{
				"semanticId": map[string]any{
					"keys": []any{
						map[string]any{"type": "GlobalReference", "value": "https://admin-shell.io/IDTA/12345"},
					},
				},
			},
			want: "https://admin-shell.io/IDTA/12345",
		},
		{
			name: "no semanticId",
			elem: map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ExtractSemanticID(c.elem)
			if got != c.want {
				t.Errorf("ExtractSemanticID() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestExtractObservedTarget(t *testing.T) {
	cases := []struct {
		name string
		ref  map[string]any
		want ObservedTarget
	}{
		{
			name: "AAS-level reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "AssetAdministrationShell", "value": "http://example.com/aas/1"},
				},
			},
			want: ObservedTarget{
				Kind:     "AssetAdministrationShell",
				TargetID: "http://example.com/aas/1",
				Path:     "",
			},
		},
		{
			name: "Submodel-only reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
				},
			},
			want: ObservedTarget{
				Kind:     "Submodel",
				TargetID: "http://example.com/sm/1",
				Path:     "",
			},
		},
		{
			name: "ConceptDescription-level reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "ConceptDescription", "value": "http://example.com/cd/1"},
				},
			},
			want: ObservedTarget{
				Kind:     "ConceptDescription",
				TargetID: "http://example.com/cd/1",
				Path:     "",
			},
		},
		{
			name: "simple property reference",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "P",
			},
		},
		{
			name: "nested SMC path",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementCollection", "value": "SMC_1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SMC_1.P",
			},
		},
		{
			name: "SubmodelElementList with index",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "Property", "value": "0"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0]",
			},
		},
		{
			name: "SML then SMC then property",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "SubmodelElementCollection", "value": "0"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0].P",
			},
		},
		{
			name: "Entity with statements",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Entity", "value": "Entity_1"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "Entity_1.P",
			},
		},
		{
			name: "nested SMLs",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "SubmodelElementList", "value": "0"},
					map[string]any{"type": "Property", "value": "1"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0][1]",
			},
		},
		{
			name: "Entity containing SML",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "Entity", "value": "E_Body"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
					map[string]any{"type": "Property", "value": "0"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "E_Body.SML_1[0]",
			},
		},
		{
			name: "SML as last key (observe list itself)",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "http://example.com/sm/1"},
					map[string]any{"type": "SubmodelElementList", "value": "SML_1"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1",
			},
		},
		{
			name: "regression: different submodel ID",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "Submodel", "value": "urn:other-submodel"},
					map[string]any{"type": "Property", "value": "P"},
				},
			},
			want: ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "urn:other-submodel",
				Path:     "P",
			},
		},
		{
			name: "empty keys",
			ref: map[string]any{
				"keys": []any{},
			},
			want: ObservedTarget{},
		},
		{
			name: "missing keys field",
			ref:  map[string]any{},
			want: ObservedTarget{},
		},
		{
			name: "unsupported key type (GlobalReference)",
			ref: map[string]any{
				"keys": []any{
					map[string]any{"type": "GlobalReference", "value": "http://example.com"},
				},
			},
			want: ObservedTarget{},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ExtractObservedTarget(c.ref)
			if got != c.want {
				t.Errorf("ExtractObservedTarget() = %+v, want %+v", got, c.want)
			}
		})
	}
}
