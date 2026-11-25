package aas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// readFullAAS queries the PostgreSQL database for the complete AAS identified
// by aasID, assembles its JSON representation from the normalized tables, and
// deserialises it via the AAS Go SDK.
func readFullAAS(ctx context.Context, q pgq.Querier, aasID string) (aastypes.IAssetAdministrationShell, error) {
	aasMap, err := assembleAASMap(ctx, q, aasID)
	if err != nil {
		return nil, err
	}
	return jsonization.AssetAdministrationShellFromJsonable(aasMap)
}

// resolveAasIDFromSurrogate resolves an aas.id surrogate key (as carried on
// a asset_information.asset_information_id or aas_submodel_reference.aas_id
// column) to the owning AAS's business identifier (aas.aas_id).
func resolveAasIDFromSurrogate(ctx context.Context, q pgq.Querier, surrogateID string) (string, error) {
	id, err := strconv.ParseInt(surrogateID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse aas surrogate %q: %w", surrogateID, err)
	}
	var aasID string
	if err := q.QueryRow(ctx, `SELECT aas_id FROM aas WHERE id = $1`, id).Scan(&aasID); err != nil {
		return "", fmt.Errorf("resolve aas surrogate %d: %w", id, err)
	}
	return aasID, nil
}

// resolveAasIDFromSubmodelReferenceKey resolves an
// aas_submodel_reference_key.reference_id column to the owning AAS's
// business identifier, via the aas_submodel_reference row it belongs to.
func resolveAasIDFromSubmodelReferenceKey(ctx context.Context, q pgq.Querier, referenceID string) (string, error) {
	id, err := strconv.ParseInt(referenceID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse aas_submodel_reference id %q: %w", referenceID, err)
	}
	var aasID string
	err = q.QueryRow(ctx, `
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

func assembleAASMap(ctx context.Context, q pgq.Querier, aasID string) (map[string]any, error) {
	root := make(map[string]any)
	root["modelType"] = "AssetAdministrationShell"
	root["id"] = aasID

	if err := queryCoreAAS(ctx, q, aasID, root); err != nil {
		return nil, err
	}
	if err := queryAssetInformation(ctx, q, aasID, root); err != nil {
		return nil, err
	}
	if err := querySubmodelReferences(ctx, q, aasID, root); err != nil {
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

func queryCoreAAS(ctx context.Context, q pgq.Querier, aasID string, root map[string]any) error {
	row := q.QueryRow(ctx, `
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
	setAASPayloads(root, r)

	return nil
}

// setAASPayloads copies the JSONB payload columns of a shell row into the
// shell map under their AAS JSON keys. The keys must be the property names of
// the AAS JSON schema: aas-core rejects any other key, derivation fails and the
// replica engine stops at that commit (the administration column is stored as
// administrative_information_payload, but its JSON key is "administration").
func setAASPayloads(root map[string]any, r aasRow) {
	setJSONBIfSet(root, "description", r.DescriptionPayload)
	setJSONBIfSet(root, "displayName", r.DisplayNamePayload)
	setJSONBIfSet(root, "administration", r.AdministrativeInformationPayload)
	setJSONBIfSet(root, "embeddedDataSpecifications", r.EmbeddedDataSpecificationPayload)
	setJSONBIfSet(root, "extensions", r.ExtensionsPayload)
	setJSONBIfSet(root, "derivedFrom", r.DerivedFromPayload)
}

func queryAssetInformation(ctx context.Context, q pgq.Querier, aasID string, root map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT ai.asset_kind, ai.global_asset_id, ai.asset_type
		FROM asset_information ai
		WHERE ai.asset_information_id = (SELECT id FROM aas WHERE aas_id = $1)
	`, aasID)

	// asset_kind is nullable in BaSyx Go's schema, so it is scanned into a
	// pointer and a NULL is reported as such rather than as a scan error.
	var assetKind *int
	var globalAssetID, assetType *string
	if err := row.Scan(&assetKind, &globalAssetID, &assetType); err != nil {
		// assetInformation is mandatory for a shell, and BaSyx Go writes the
		// row together with the shell, so a missing row is an error too. It
		// would fail anyway, in the SDK's deserialisation of the shell; this
		// says which row is missing.
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("aas %q has no asset_information row: %w", aasID, err)
		}
		return fmt.Errorf("query asset information: %w", err)
	}
	// assetKind is mandatory and the metamodel defines no default. BaSyx Go
	// always writes a value, so NULL or an unknown value means hand-edited
	// data or SDKs that disagree on the enum; either stops the derivation
	// instead of inventing a kind. BaSyx' own read maps both to Type
	// (resolveAssetKind), the Go zero value of the enum.
	if assetKind == nil {
		return fmt.Errorf("aas %q: asset_kind is NULL", aasID)
	}
	kindName, ok := assetKindName(*assetKind)
	if !ok {
		return fmt.Errorf("aas %q: unknown asset_kind %d", aasID, *assetKind)
	}

	ai := make(map[string]any)
	// NOTE: no "modelType" here — AssetInformation is not a Referable in the
	// AAS metamodel and does not carry modelType, and the SDK's deserializer
	// rejects unknown properties (a strict decode that caught this adapter
	// emitting "modelType": "AssetInformation" into every AAS payload).
	ai["assetKind"] = kindName
	if globalAssetID != nil {
		ai["globalAssetId"] = *globalAssetID
	}
	if assetType != nil {
		ai["assetType"] = *assetType
	}
	root["assetInformation"] = ai
	return nil
}

func querySubmodelReferences(ctx context.Context, q pgq.Querier, aasID string, root map[string]any) error {
	rows, err := q.Query(ctx, `
		SELECT sr.id, sr.type
		FROM aas_submodel_reference sr
		WHERE sr.aas_id = (SELECT id FROM aas WHERE aas_id = $1)
		ORDER BY sr.position
	`, aasID)
	if err != nil {
		return fmt.Errorf("query submodel refs: %w", err)
	}
	// Read every reference before querying its keys: on a single connection
	// (the replica transaction's) a query while rows is open fails with
	// "conn busy".
	type refRow struct {
		id  int64
		typ int
	}
	var list []refRow
	for rows.Next() {
		var r refRow
		if err := rows.Scan(&r.id, &r.typ); err != nil {
			rows.Close()
			return fmt.Errorf("scan submodel ref: %w", err)
		}
		list = append(list, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate submodel refs: %w", err)
	}

	var refs []any
	for _, r := range list {
		keys, err := queryReferenceKeys(ctx, q, r.id)
		if err != nil {
			return fmt.Errorf("query ref keys: %w", err)
		}
		refType, err := referenceTypeName(r.typ)
		if err != nil {
			return fmt.Errorf("aas %q submodel reference: %w", aasID, err)
		}
		refs = append(refs, map[string]any{"type": refType, "keys": keys})
	}
	if len(refs) > 0 {
		root["submodels"] = refs
	}
	return nil
}

func queryReferenceKeys(ctx context.Context, q pgq.Querier, refID int64) ([]any, error) {
	rows, err := q.Query(ctx, `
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
		keyType, err := keyTypeName(kt)
		if err != nil {
			return nil, err
		}
		key := map[string]any{
			"type":  keyType,
			"value": val,
		}
		keys = append(keys, key)
	}
	// rows.Next also returns false on a read error; without this check a
	// failed read looked like a shorter key list.
	return keys, rows.Err()
}

// keyTypeName maps the BaSyx-Go integer reference key `type` (persisted as
// int(aastypes.KeyTypes)) to the spec KeyTypes literal, via the SDK's own
// table. An unknown value is an error, as for asset_kind.
func keyTypeName(t int) (string, error) {
	if s, ok := stringification.KeyTypesToString(aastypes.KeyTypes(t)); ok {
		return s, nil
	}
	return "", fmt.Errorf("unknown KeyTypes value %d", t)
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

// setJSONBIfSet sets m[key] to the JSON payload of a JSONB column unless the
// payload is absent. BaSyx Go stores an absent optional attribute not only as
// NULL but also as JSON null, {} or [], and its REST API omits all of
// them. Passing them on broke the events: aas-core rejects an empty Reference
// ("required property 'type' is missing"), and an empty list violates the AAS
// constraint "not set or at least one item".
func setJSONBIfSet(m map[string]any, key string, payload *string) {
	if val, ok := jsonbValue(payload); ok {
		m[key] = val
	}
}

// jsonbValue parses a JSONB payload; ok is false when it is absent (NULL,
// empty, JSON null, {} or []) or not valid JSON. Invalid JSON is dropped
// rather than reported because it cannot occur: PostgreSQL validates a jsonb
// value on write and returns its canonical text on read.
func jsonbValue(payload *string) (val any, ok bool) {
	if payload == nil || *payload == "" {
		return nil, false
	}
	if err := json.Unmarshal([]byte(*payload), &val); err != nil {
		return nil, false
	}
	switch v := val.(type) {
	case nil:
		return nil, false
	case map[string]any:
		return v, len(v) > 0
	case []any:
		return v, len(v) > 0
	}
	return val, true
}

// assetKindName maps the BaSyx-Go integer asset_kind to the spec AssetKind
// literal via the SDK's own table, rather than a hand-written switch that can
// silently desync from it (see keyTypeName in postgres/scanner for the enum
// this already happened to once). ok is false for a value the SDK does not
// know.
func assetKindName(kind int) (string, bool) {
	return stringification.AssetKindToString(aastypes.AssetKind(kind))
}

// referenceTypeName maps the BaSyx-Go integer reference `type` to the spec
// ReferenceTypes literal via the SDK's own table. An unknown value is an
// error, as for asset_kind.
func referenceTypeName(t int) (string, error) {
	if s, ok := stringification.ReferenceTypesToString(aastypes.ReferenceTypes(t)); ok {
		return s, nil
	}
	return "", fmt.Errorf("unknown ReferenceTypes value %d", t)
}
