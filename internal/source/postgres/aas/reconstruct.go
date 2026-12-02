package aas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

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
	// The thumbnail row's id is the shell's surrogate, as asset_information's
	// is. A thumbnail without a value is no thumbnail: BaSyx keeps the row
	// and sets its value to NULL on DELETE …/thumbnail.
	row := q.QueryRow(ctx, `
		SELECT ai.asset_information_id, ai.asset_kind, ai.global_asset_id, ai.asset_type,
			t.value, t.content_type
		FROM asset_information ai
		LEFT JOIN thumbnail_file_element t ON t.id = ai.asset_information_id
		WHERE ai.asset_information_id = (SELECT id FROM aas WHERE aas_id = $1)
	`, aasID)

	// asset_kind is nullable in BaSyx Go's schema, so it is scanned into a
	// pointer and a NULL is reported as such rather than as a scan error.
	var surrogate int64
	var assetKind *int
	var globalAssetID, assetType, thumbPath, thumbContentType *string
	if err := row.Scan(&surrogate, &assetKind, &globalAssetID, &assetType, &thumbPath, &thumbContentType); err != nil {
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
	// Empty strings are absent, as in BaSyx' buildAssetInformationFromCoreRow.
	setIfNotEmpty(ai, "globalAssetId", deref(globalAssetID))
	setIfNotEmpty(ai, "assetType", deref(assetType))
	if path := deref(thumbPath); path != "" {
		thumb := map[string]any{"path": path}
		setIfNotEmpty(thumb, "contentType", deref(thumbContentType))
		ai["defaultThumbnail"] = thumb
	}
	ids, err := querySpecificAssetIDs(ctx, q, surrogate)
	if err != nil {
		return fmt.Errorf("aas %q specificAssetIds: %w", aasID, err)
	}
	if len(ids) > 0 {
		ai["specificAssetIds"] = ids
	}
	root["assetInformation"] = ai
	return nil
}

// querySpecificAssetIDs reads a shell's specificAssetIds as BaSyx Go 1.1.5
// does (readSpecificAssetIDsByAssetInformationID): the specific_asset_id rows
// of the shell's asset information, in position order. Registry rows share
// the table but have no asset_information_id. The semanticId is stored only
// in specific_asset_id_payload, as a whole Reference. The externalSubjectId
// and the supplementalSemanticIds are references stored as rows and keys,
// with only their referredSemanticId in a payload table.
func querySpecificAssetIDs(ctx context.Context, q pgq.Querier, assetInformationID int64) ([]any, error) {
	rows, err := q.Query(ctx, `
		SELECT s.id, s.name, s.value, sp.semantic_id_payload::text
		FROM specific_asset_id s
		LEFT JOIN specific_asset_id_payload sp ON sp.specific_asset_id = s.id
		WHERE s.asset_information_id = $1
		ORDER BY s.position, s.id
	`, assetInformationID)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	type idRow struct {
		id          int64
		name, value string
		semanticID  *string
	}
	// Read every row before the per-row queries: on a single connection a
	// query while rows is open fails with "conn busy".
	var list []idRow
	for rows.Next() {
		var r idRow
		if err := rows.Scan(&r.id, &r.name, &r.value, &r.semanticID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan: %w", err)
		}
		list = append(list, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate: %w", err)
	}

	out := make([]any, 0, len(list))
	for _, r := range list {
		m := map[string]any{"name": r.name, "value": r.value}
		semanticID, err := referencePayload(r.semanticID)
		if err != nil {
			return nil, fmt.Errorf("%s semanticId: %w", r.name, err)
		}
		if semanticID != nil {
			m["semanticId"] = semanticID
		}
		ext, err := queryExternalSubjectID(ctx, q, r.id)
		if err != nil {
			return nil, fmt.Errorf("%s externalSubjectId: %w", r.name, err)
		}
		if ext != nil {
			m["externalSubjectId"] = ext
		}
		supp, err := querySupplementalSemanticIDs(ctx, q, r.id)
		if err != nil {
			return nil, fmt.Errorf("%s supplementalSemanticIds: %w", r.name, err)
		}
		if len(supp) > 0 {
			m["supplementalSemanticIds"] = supp
		}
		out = append(out, m)
	}
	return out, nil
}

// queryExternalSubjectID reads the externalSubjectId of the specificAssetId
// with surrogate id. The reference row has the same id. Without a row there
// is no externalSubjectId.
func queryExternalSubjectID(ctx context.Context, q pgq.Querier, id int64) (map[string]any, error) {
	var refType int
	var payload *string
	err := q.QueryRow(ctx, `
		SELECT r.type,
			(SELECT p.parent_reference_payload::text
			 FROM specific_asset_id_external_subject_id_reference_payload p
			 WHERE p.reference_id = r.id ORDER BY p.id LIMIT 1)
		FROM specific_asset_id_external_subject_id_reference r
		WHERE r.id = $1
	`, id).Scan(&refType, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	return buildReference(ctx, q, "specific_asset_id_external_subject_id_reference_key", id, refType, payload, false)
}

// querySupplementalSemanticIDs reads the supplementalSemanticIds of the
// specificAssetId with surrogate id, in position order.
func querySupplementalSemanticIDs(ctx context.Context, q pgq.Querier, id int64) ([]any, error) {
	rows, err := q.Query(ctx, `
		SELECT r.id, r.type,
			(SELECT p.parent_reference_payload::text
			 FROM specific_asset_id_supplemental_semantic_id_reference_payload p
			 WHERE p.reference_id = r.id ORDER BY p.id LIMIT 1)
		FROM specific_asset_id_supplemental_semantic_id_reference r
		WHERE r.specific_asset_id_id = $1
		ORDER BY r.position, r.id
	`, id)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	list, err := scanReferenceRows(rows)
	if err != nil {
		return nil, err
	}
	var out []any
	for _, r := range list {
		ref, err := buildReference(ctx, q, "specific_asset_id_supplemental_semantic_id_reference_key", r.id, r.typ, r.payload, false)
		if err != nil {
			return nil, err
		}
		if ref != nil {
			out = append(out, ref)
		}
	}
	return out, nil
}

func querySubmodelReferences(ctx context.Context, q pgq.Querier, aasID string, root map[string]any) error {
	rows, err := q.Query(ctx, `
		SELECT sr.id, sr.type,
			(SELECT p.parent_reference_payload::text
			 FROM aas_submodel_reference_payload p
			 WHERE p.reference_id = sr.id ORDER BY p.id LIMIT 1)
		FROM aas_submodel_reference sr
		WHERE sr.aas_id = (SELECT id FROM aas WHERE aas_id = $1)
		ORDER BY sr.position, sr.id
	`, aasID)
	if err != nil {
		return fmt.Errorf("query submodel refs: %w", err)
	}
	list, err := scanReferenceRows(rows)
	if err != nil {
		return fmt.Errorf("submodel refs: %w", err)
	}

	var refs []any
	for _, r := range list {
		ref, err := buildReference(ctx, q, "aas_submodel_reference_key", r.id, r.typ, r.payload, true)
		if err != nil {
			return fmt.Errorf("aas %q submodel reference: %w", aasID, err)
		}
		if ref != nil {
			refs = append(refs, ref)
		}
	}
	if len(refs) > 0 {
		root["submodels"] = refs
	}
	return nil
}

type referenceRow struct {
	id      int64
	typ     int
	payload *string
}

// scanReferenceRows reads (id, type, payload) rows to the end and closes
// them, so that the caller can query each reference's keys on the same
// connection.
func scanReferenceRows(rows pgx.Rows) ([]referenceRow, error) {
	var list []referenceRow
	for rows.Next() {
		var r referenceRow
		if err := rows.Scan(&r.id, &r.typ, &r.payload); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan reference: %w", err)
		}
		list = append(list, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate references: %w", err)
	}
	return list, nil
}

// buildReference assembles a Reference as BaSyx Go 1.1.5 reads it
// (descriptors.readContextReferences1ToManyByOwnerIDs). The type comes from
// the reference row and the keys from keyTable. The payload supplies only the
// referredSemanticId. For a submodel reference the payload holds the whole
// Reference as written (fullPayload). For the other references it holds the
// referredSemanticId itself. A reference without keys is nil: the metamodel
// requires at least one key, and BaSyx refuses to write a reference without.
func buildReference(ctx context.Context, q pgq.Querier, keyTable string, refID int64, refType int, payload *string, fullPayload bool) (map[string]any, error) {
	keys, err := queryReferenceKeys(ctx, q, keyTable, refID)
	if err != nil {
		return nil, fmt.Errorf("query ref keys: %w", err)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	typeName, err := referenceTypeName(refType)
	if err != nil {
		return nil, err
	}
	ref := map[string]any{"type": typeName, "keys": keys}
	referred, err := referencePayload(payload)
	if err != nil {
		return nil, fmt.Errorf("referredSemanticId: %w", err)
	}
	if fullPayload && referred != nil {
		referred, _ = referred["referredSemanticId"].(map[string]any)
	}
	if len(referred) > 0 {
		ref["referredSemanticId"] = referred
	}
	return ref, nil
}

// referencePayload decodes a JSONB column that holds a Reference. NULL, JSON
// null, {} and [] are absent, as in BaSyx' parseReferencePayload. BaSyx
// writes {} for a supplementalSemanticId without a referredSemanticId. JSON
// that is not an object is an error, in BaSyx as here.
func referencePayload(payload *string) (map[string]any, error) {
	if payload == nil {
		return nil, nil
	}
	switch strings.TrimSpace(*payload) {
	case "", "null", "{}", "[]":
		return nil, nil
	}
	var ref map[string]any
	if err := json.Unmarshal([]byte(*payload), &ref); err != nil {
		return nil, fmt.Errorf("decode reference payload: %w", err)
	}
	if len(ref) == 0 {
		return nil, nil
	}
	return ref, nil
}

// queryReferenceKeys reads the keys of reference refID from keyTable, in the
// order BaSyx reads them.
func queryReferenceKeys(ctx context.Context, q pgq.Querier, keyTable string, refID int64) ([]any, error) {
	rows, err := q.Query(ctx, `
		SELECT k.type, k.value
		FROM `+keyTable+` k
		WHERE k.reference_id = $1
		ORDER BY k.position, k.id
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
		keys = append(keys, map[string]any{"type": keyType, "value": val})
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
