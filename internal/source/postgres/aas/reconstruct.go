package aas

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5/pgxpool"
)

// readFullAAS queries the PostgreSQL database for the complete AAS identified
// by aasID, assembles its JSON representation from the normalized tables, and
// deserialises it via the AAS Go SDK.
func readFullAAS(ctx context.Context, pool *pgxpool.Pool, aasID string) (aastypes.IAssetAdministrationShell, error) {
	aasMap, err := assembleAASMap(ctx, pool, aasID)
	if err != nil {
		return nil, err
	}
	return jsonization.AssetAdministrationShellFromJsonable(aasMap)
}

// resolveAasIDFromSurrogate resolves an aas.id surrogate key (as carried on
// a asset_information.asset_information_id or aas_submodel_reference.aas_id
// column) to the owning AAS's business identifier (aas.aas_id).
func resolveAasIDFromSurrogate(ctx context.Context, pool *pgxpool.Pool, surrogateID string) (string, error) {
	id, err := strconv.ParseInt(surrogateID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse aas surrogate %q: %w", surrogateID, err)
	}
	var aasID string
	if err := pool.QueryRow(ctx, `SELECT aas_id FROM aas WHERE id = $1`, id).Scan(&aasID); err != nil {
		return "", fmt.Errorf("resolve aas surrogate %d: %w", id, err)
	}
	return aasID, nil
}

// resolveAasIDFromSubmodelReferenceKey resolves an
// aas_submodel_reference_key.reference_id column to the owning AAS's
// business identifier, via the aas_submodel_reference row it belongs to.
func resolveAasIDFromSubmodelReferenceKey(ctx context.Context, pool *pgxpool.Pool, referenceID string) (string, error) {
	id, err := strconv.ParseInt(referenceID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse aas_submodel_reference id %q: %w", referenceID, err)
	}
	var aasID string
	err = pool.QueryRow(ctx, `
		SELECT a.aas_id
		FROM aas_submodel_reference r
		JOIN aas a ON a.id = r.aas_id
		WHERE r.id = $1
	`, id).Scan(&aasID)
	if err != nil {
		return "", fmt.Errorf("resolve aas_submodel_reference_key reference %d: %w", id, err)
	}
	return aasID, nil
}

func assembleAASMap(ctx context.Context, pool *pgxpool.Pool, aasID string) (map[string]any, error) {
	root := make(map[string]any)
	root["modelType"] = "AssetAdministrationShell"
	root["id"] = aasID

	if err := queryCoreAAS(ctx, pool, aasID, root); err != nil {
		return nil, err
	}
	if err := queryAssetInformation(ctx, pool, aasID, root); err != nil {
		return nil, err
	}
	if err := querySubmodelReferences(ctx, pool, aasID, root); err != nil {
		return nil, err
	}

	return root, nil
}

type aasRow struct {
	IDShort                          *string
	Category                         *string
	DescriptionPayload               *string
	DisplayNamePayload               *string
	AdministrativeInformationPayload *string
	EmbeddedDataSpecificationPayload *string
	ExtensionsPayload                *string
	DerivedFromPayload               *string
}

func queryCoreAAS(ctx context.Context, pool *pgxpool.Pool, aasID string, root map[string]any) error {
	row := pool.QueryRow(ctx, `
		SELECT a.id_short, a.category,
			ap.description_payload,
			ap.displayname_payload,
			ap.administrative_information_payload,
			ap.embedded_data_specification_payload,
			ap.extensions_payload,
			ap.derived_from_payload
		FROM aas a
		LEFT JOIN aas_payload ap ON ap.aas_id = a.id
		WHERE a.aas_id = $1
	`, aasID)

	var r aasRow
	if err := row.Scan(
		&r.IDShort, &r.Category,
		&r.DescriptionPayload, &r.DisplayNamePayload,
		&r.AdministrativeInformationPayload,
		&r.EmbeddedDataSpecificationPayload,
		&r.ExtensionsPayload, &r.DerivedFromPayload,
	); err != nil {
		return fmt.Errorf("query core aas: %w", err)
	}

	setIfNotEmpty(root, "idShort", deref(r.IDShort))
	setIfNotEmpty(root, "category", deref(r.Category))
	setJSONBIfSet(root, "description", r.DescriptionPayload)
	setJSONBIfSet(root, "displayName", r.DisplayNamePayload)
	setJSONBIfSet(root, "administrativeInformation", r.AdministrativeInformationPayload)
	setJSONBIfSet(root, "embeddedDataSpecifications", r.EmbeddedDataSpecificationPayload)
	setJSONBIfSet(root, "extensions", r.ExtensionsPayload)
	setJSONBIfSet(root, "derivedFrom", r.DerivedFromPayload)

	return nil
}

func queryAssetInformation(ctx context.Context, pool *pgxpool.Pool, aasID string, root map[string]any) error {
	row := pool.QueryRow(ctx, `
		SELECT ai.asset_kind, ai.global_asset_id, ai.asset_type
		FROM asset_information ai
		WHERE ai.asset_information_id = (SELECT id FROM aas WHERE aas_id = $1)
	`, aasID)

	var assetKind int
	var globalAssetID, assetType *string
	if err := row.Scan(&assetKind, &globalAssetID, &assetType); err != nil {
		// No asset information is valid (e.g. on delete synthetic events,
		// or an AAS without asset information).
		return nil
	}

	ai := make(map[string]any)
	// NOTE: no "modelType" here — AssetInformation is not a Referable in the
	// AAS metamodel and does not carry modelType, and the SDK's deserializer
	// rejects unknown properties (a strict decode that caught this adapter
	// emitting "modelType": "AssetInformation" into every AAS payload).
	ai["assetKind"] = assetKindName(assetKind)
	if globalAssetID != nil {
		ai["globalAssetId"] = *globalAssetID
	}
	if assetType != nil {
		ai["assetType"] = *assetType
	}
	root["assetInformation"] = ai
	return nil
}

func querySubmodelReferences(ctx context.Context, pool *pgxpool.Pool, aasID string, root map[string]any) error {
	rows, err := pool.Query(ctx, `
		SELECT sr.id, sr.type
		FROM aas_submodel_reference sr
		WHERE sr.aas_id = (SELECT id FROM aas WHERE aas_id = $1)
		ORDER BY sr.position
	`, aasID)
	if err != nil {
		return fmt.Errorf("query submodel refs: %w", err)
	}
	defer rows.Close()

	var refs []any
	for rows.Next() {
		var refID int64
		var refType int
		if err := rows.Scan(&refID, &refType); err != nil {
			return fmt.Errorf("scan submodel ref: %w", err)
		}

		ref := make(map[string]any)
		ref["type"] = referenceTypeName(refType)
		keys, err := queryReferenceKeys(ctx, pool, refID)
		if err != nil {
			return fmt.Errorf("query ref keys: %w", err)
		}
		ref["keys"] = keys
		refs = append(refs, ref)
	}
	if len(refs) > 0 {
		root["submodels"] = refs
	}
	return nil
}

func queryReferenceKeys(ctx context.Context, pool *pgxpool.Pool, refID int64) ([]any, error) {
	rows, err := pool.Query(ctx, `
		SELECT k.type, k.value
		FROM aas_submodel_reference_key k
		WHERE k.reference_id = $1
		ORDER BY k.position
	`, refID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var keys []any
	for rows.Next() {
		var kt int
		var val string
		if err := rows.Scan(&kt, &val); err != nil {
			return nil, err
		}
		key := map[string]any{
			"type":  keyTypeName(kt),
			"value": val,
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// keyTypeName maps the BaSyx-Go integer reference key `type` (persisted as
// int(aastypes.KeyTypes)) to the spec KeyTypes literal, via the SDK's own table.
func keyTypeName(t int) string {
	if s, ok := stringification.KeyTypesToString(aastypes.KeyTypes(t)); ok {
		return s
	}
	return "GlobalReference"
}

// --- helpers ---

func setIfNotEmpty(m map[string]any, key, val string) {
	if val != "" {
		m[key] = val
	}
}

// deref reads an optional text column, mapping SQL NULL to "". id_short and
// category are optional per the AAS metamodel, so the query can legitimately
// return SQL NULL for either — a NULL is treated the same as absent, not as
// an error. Mirrors internal/source/postgres/submodel/reconstruct.go's helper
// of the same name and contract.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func setJSONBIfSet(m map[string]any, key string, payload *string) {
	if payload == nil || *payload == "" || *payload == "null" {
		return
	}
	var val any
	if err := json.Unmarshal([]byte(*payload), &val); err == nil {
		m[key] = val
	}
}

// assetKindName maps the BaSyx-Go integer asset_kind to the spec AssetKind
// literal via the SDK's own table, rather than a hand-written switch that can
// silently desync from it (see keyTypeName in postgres/scanner for the enum
// this already happened to once).
func assetKindName(kind int) string {
	if s, ok := stringification.AssetKindToString(aastypes.AssetKind(kind)); ok {
		return s
	}
	return "Instance"
}

// referenceTypeName maps the BaSyx-Go integer reference `type` to the spec
// ReferenceTypes literal via the SDK's own table.
func referenceTypeName(t int) string {
	if s, ok := stringification.ReferenceTypesToString(aastypes.ReferenceTypes(t)); ok {
		return s
	}
	return "ModelReference"
}
