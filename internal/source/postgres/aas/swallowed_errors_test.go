package aas

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// A read error during reconstruction stops the engine rather than publishing
// an incomplete shell. Before, any scan error dropped the asset information
// silently. assetInformation is mandatory, so a missing asset_information row
// is an error as well.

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
}

// asset_kind is a nullable column in BaSyx Go's schema, and BaSyx' own read
// path maps NULL and any unknown value to Type (resolveAssetKind). Neither
// may stop the engine or drop the asset information.
func TestAssetInformationAssetKindFallback(t *testing.T) {
	for name, kind := range map[string]any{"NULL": nil, "unknown": 99} {
		t.Run(name, func(t *testing.T) {
			shell, err := assembleShell(t, pgqtest.Rule{Match: assetInfo, Rows: [][]any{{kind, "urn:asset", nil}}})
			if err != nil {
				t.Fatalf("assembleAASMap: %v", err)
			}
			ai, ok := shell["assetInformation"].(map[string]any)
			if !ok || ai["assetKind"] != "Type" {
				t.Errorf("assetInformation = %v, want assetKind Type", shell["assetInformation"])
			}
		})
	}
}

func TestMissingAssetInformationRowIsAnError(t *testing.T) {
	_, err := assembleShell(t, pgqtest.Rule{Match: assetInfo})
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("assembleAASMap error = %v, want %v", err, pgx.ErrNoRows)
	}
}

func TestShellReadErrorsPropagate(t *testing.T) {
	ref := [][]any{{int64(3), 0}}
	key := [][]any{{keyTypeSM, "urn:sm"}}
	for name, rule := range map[string]pgqtest.Rule{
		"asset information scan":   {Match: assetInfo, Err: errBoom},
		"reference list query":     {Match: smRefs, Err: errBoom},
		"reference list scan":      {Match: smRefs, Rows: ref, ScanErr: map[int]error{0: errBoom}},
		"reference list iteration": {Match: smRefs, Rows: ref, IterErr: errBoom},
		"reference keys query":     {Match: smRefKeys, Err: errBoom},
		"reference keys scan":      {Match: smRefKeys, Rows: key, ScanErr: map[int]error{0: errBoom}},
		"reference keys iteration": {Match: smRefKeys, Rows: key, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, rule)
			if !errors.Is(err, errBoom) {
				t.Fatalf("assembleAASMap error = %v, want %v", err, errBoom)
			}
		})
	}
}
