package aas

import (
	"context"
	"errors"
	"strings"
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
	specific    = "FROM specific_asset_id s"
	extRef      = "FROM specific_asset_id_external_subject_id_reference r"
	extKeys     = "FROM specific_asset_id_external_subject_id_reference_key k"
	suppRefs    = "FROM specific_asset_id_supplemental_semantic_id_reference r"
	suppKeys    = "FROM specific_asset_id_supplemental_semantic_id_reference_key k"
	keyTypeSM   = 20 // aastypes.KeyTypesSubmodel
	keyTypeGR   = 11 // aastypes.KeyTypesGlobalReference
	assetKindIn = 1  // aastypes.AssetKindInstance
	refExternal = 0  // aastypes.ReferenceTypesExternalReference
	refModel    = 1  // aastypes.ReferenceTypesModelReference
)

// globalRef is a JSONB payload holding an ExternalReference to value.
func globalRef(value string) string {
	return `{"type": "ExternalReference", "keys": [{"type": "GlobalReference", "value": "` + value + `"}]}`
}

func shellRules(override ...pgqtest.Rule) []pgqtest.Rule {
	base := []pgqtest.Rule{
		{Match: aasCore, Rows: [][]any{{"shell", nil, nil, nil, nil, nil, nil, nil}}},
		{Match: assetInfo, Rows: [][]any{{int64(1), assetKindIn, "urn:asset", nil, "/thumb.png", "image/png"}}},
		{Match: specific, Rows: [][]any{{int64(5), "serial", "S1", globalRef("urn:serial")}}},
		{Match: extRef, Rows: [][]any{{refExternal, globalRef("urn:subject:semantic")}}},
		{Match: extKeys, Rows: [][]any{{keyTypeGR, "urn:subject"}}},
		{Match: suppRefs, Rows: [][]any{{int64(8), refExternal, "{}"}}},
		{Match: suppKeys, Rows: [][]any{{keyTypeGR, "urn:supp"}}},
		{Match: smRefs, Rows: [][]any{{int64(3), refModel, nil}}},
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

// assetKind is mandatory and has no default in the metamodel, and BaSyx Go
// always writes a value. A NULL or unknown asset_kind stops the derivation
// instead of publishing an invented kind.
func TestInvalidAssetKindIsAnError(t *testing.T) {
	for name, tc := range map[string]struct {
		kind any
		want string
	}{
		"NULL":    {nil, "asset_kind is NULL"},
		"unknown": {99, "unknown asset_kind 99"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, pgqtest.Rule{Match: assetInfo, Rows: [][]any{{int64(1), tc.kind, "urn:asset", nil, nil, nil}}})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("assembleAASMap error = %v, want %q", err, tc.want)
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
	ref := [][]any{{int64(3), refModel, nil}}
	key := [][]any{{keyTypeSM, "urn:sm"}}
	sid := [][]any{{int64(5), "serial", "S1", nil}}
	supp := [][]any{{int64(8), refExternal, nil}}
	gkey := [][]any{{keyTypeGR, "urn:x"}}
	for name, rule := range map[string]pgqtest.Rule{
		"specificAssetIds query":                 {Match: specific, Err: errBoom},
		"specificAssetIds scan":                  {Match: specific, Rows: sid, ScanErr: map[int]error{0: errBoom}},
		"specificAssetIds iteration":             {Match: specific, Rows: sid, IterErr: errBoom},
		"externalSubjectId read":                 {Match: extRef, Err: errBoom},
		"externalSubjectId keys query":           {Match: extKeys, Err: errBoom},
		"externalSubjectId keys scan":            {Match: extKeys, Rows: gkey, ScanErr: map[int]error{0: errBoom}},
		"externalSubjectId keys iteration":       {Match: extKeys, Rows: gkey, IterErr: errBoom},
		"supplementalSemanticIds query":          {Match: suppRefs, Err: errBoom},
		"supplementalSemanticIds scan":           {Match: suppRefs, Rows: supp, ScanErr: map[int]error{0: errBoom}},
		"supplementalSemanticIds iteration":      {Match: suppRefs, Rows: supp, IterErr: errBoom},
		"supplementalSemanticIds keys query":     {Match: suppKeys, Err: errBoom},
		"supplementalSemanticIds keys iteration": {Match: suppKeys, Rows: gkey, IterErr: errBoom},
		"asset information scan":                 {Match: assetInfo, Err: errBoom},
		"reference list query":                   {Match: smRefs, Err: errBoom},
		"reference list scan":                    {Match: smRefs, Rows: ref, ScanErr: map[int]error{0: errBoom}},
		"reference list iteration":               {Match: smRefs, Rows: ref, IterErr: errBoom},
		"reference keys query":                   {Match: smRefKeys, Err: errBoom},
		"reference keys scan":                    {Match: smRefKeys, Rows: key, ScanErr: map[int]error{0: errBoom}},
		"reference keys iteration":               {Match: smRefKeys, Rows: key, IterErr: errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, rule)
			if !errors.Is(err, errBoom) {
				t.Fatalf("assembleAASMap error = %v, want %v", err, errBoom)
			}
		})
	}
}
