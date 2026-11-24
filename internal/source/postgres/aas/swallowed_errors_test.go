package aas

import (
	"context"
	"errors"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// A read error during reconstruction stops the engine rather than publishing
// an incomplete shell: a missing asset_information row is an absent
// attribute, every other error reaches the caller. Before, any scan error
// dropped the asset information silently.

var errBoom = errors.New("boom")

const (
	aasCore     = "FROM aas a LEFT JOIN"
	assetInfo   = "FROM asset_information ai"
	smRefs      = "FROM aas_submodel_reference sr"
	smRefKeys   = "FROM aas_submodel_reference_key k"
	keyTypeSM   = 20 // aastypes.KeyTypesSubmodel
	assetKindIn = 1  // aastypes.AssetKindInstance
)

func shellRules(override ...pgqtest.Rule) []pgqtest.Rule {
	base := []pgqtest.Rule{
		{Match: aasCore, Rows: [][]any{{"shell", nil, nil, nil, nil, nil, nil, nil}}},
		{Match: assetInfo, Rows: [][]any{{assetKindIn, "urn:asset", nil}}},
		{Match: smRefs, Rows: [][]any{{int64(3), 0}}},
		{Match: smRefKeys, Rows: [][]any{{keyTypeSM, "urn:sm"}}},
	}
	for i, r := range base {
		for _, o := range override {
			if o.Match == r.Match {
				base[i] = o
			}
		}
	}
	return base
}

func assembleShell(t *testing.T, override ...pgqtest.Rule) (map[string]any, error) {
	t.Helper()
	q := &pgqtest.Querier{T: t, Rules: shellRules(override...)}
	return assembleAASMap(context.Background(), q, "urn:aas")
}

func TestAssetInformation(t *testing.T) {
	shell, err := assembleShell(t)
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	ai, ok := shell["assetInformation"].(map[string]any)
	if !ok || ai["assetKind"] != "Instance" {
		t.Errorf("assetInformation = %v, want assetKind Instance", shell["assetInformation"])
	}
	if _, ok := shell["submodels"]; !ok {
		t.Errorf("submodels missing: %v", shell)
	}

	shell, err = assembleShell(t, pgqtest.Rule{Match: assetInfo})
	if err != nil {
		t.Fatalf("no asset_information row: assembleAASMap: %v", err)
	}
	if _, ok := shell["assetInformation"]; ok {
		t.Errorf("no asset_information row: assetInformation present: %v", shell)
	}
}

// asset_kind is a nullable column in BaSyx Go's schema, and BaSyx' own read
// path maps NULL to Type (resolveAssetKind). A NULL must neither stop the
// engine nor drop the asset information.
func TestAssetInformationNullAssetKind(t *testing.T) {
	shell, err := assembleShell(t, pgqtest.Rule{Match: assetInfo, Rows: [][]any{{nil, "urn:asset", nil}}})
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	ai, ok := shell["assetInformation"].(map[string]any)
	if !ok || ai["assetKind"] != "Type" {
		t.Errorf("assetInformation = %v, want assetKind Type", shell["assetInformation"])
	}
}

func TestShellReadErrorsPropagate(t *testing.T) {
	for name, rule := range map[string]pgqtest.Rule{
		"asset information scan":   {Match: assetInfo, Err: errBoom},
		"reference keys scan":      {Match: smRefKeys, Rows: [][]any{{keyTypeSM, "urn:sm"}}, ScanErr: map[int]error{0: errBoom}},
		"reference keys iteration": {Match: smRefKeys, Rows: [][]any{{keyTypeSM, "urn:sm"}}, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, rule)
			if !errors.Is(err, errBoom) {
				t.Fatalf("assembleAASMap error = %v, want %v", err, errBoom)
			}
		})
	}
}
