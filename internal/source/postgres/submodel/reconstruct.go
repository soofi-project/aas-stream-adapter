package submodel

import (
	"context"
	"encoding/base64"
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

func readFullSubmodel(ctx context.Context, q pgq.Querier, smID string) (aastypes.ISubmodel, error) {
	smMap, err := assembleSubmodelMap(ctx, q, smID)
	if err != nil {
		return nil, err
	}
	return jsonization.SubmodelFromJsonable(smMap)
}

func assembleSubmodelMap(ctx context.Context, q pgq.Querier, smID string) (map[string]any, error) {
	root := make(map[string]any)
	root["modelType"] = "Submodel"
	root["id"] = smID

	if err := queryCoreSubmodel(ctx, q, smID, root); err != nil {
		return nil, err
	}
	if err := querySubmodelElements(ctx, q, smID, root); err != nil {
		return nil, err
	}

	return root, nil
}

type submodelRow struct {
	ID int64
	// Pointers: submodel.id_short, .category and .kind are all nullable in
	// base.sql, exactly like their submodel_element counterparts. A plain
	// string here fails the scan on a NULL, and the replica engine stops at
	// that commit.
	IDShort                          *string
	Category                         *string
	Kind                             *int
	DescriptionPayload               *string
	DisplayNamePayload               *string
	AdministrativeInformationPayload *string
	EmbeddedDataSpecificationPayload *string
	ExtensionsPayload                *string
	QualifiersPayload                *string
	SupplementalSemanticIDsPayload   *string
}

func queryCoreSubmodel(ctx context.Context, q pgq.Querier, smID string, root map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT s.id, s.id_short, s.category, s.kind,
			sp.description_payload,
			sp.displayname_payload,
			sp.administrative_information_payload,
			sp.embedded_data_specification_payload,
			sp.extensions_payload,
			sp.qualifiers_payload,
			sp.supplemental_semantic_ids_payload
		FROM submodel s
		LEFT JOIN submodel_payload sp ON sp.submodel_id = s.id
		WHERE s.submodel_identifier = $1
	`, smID)

	var r submodelRow
	if err := row.Scan(
		&r.ID, &r.IDShort, &r.Category, &r.Kind,
		&r.DescriptionPayload, &r.DisplayNamePayload,
		&r.AdministrativeInformationPayload,
		&r.EmbeddedDataSpecificationPayload,
		&r.ExtensionsPayload,
		&r.QualifiersPayload,
		&r.SupplementalSemanticIDsPayload,
	); err != nil {
		return fmt.Errorf("query core submodel: %w", err)
	}

	setIfNotEmpty(root, "idShort", deref(r.IDShort))
	setIfNotEmpty(root, "category", deref(r.Category))
	// kind is optional: a NULL kind is omitted rather than defaulted, since
	// inventing a value the database does not hold would be a worse answer
	// than leaving the attribute out. An unknown value is an error.
	if r.Kind != nil {
		kind, err := modellingKindName(*r.Kind)
		if err != nil {
			return fmt.Errorf("submodel %q: %w", smID, err)
		}
		root["kind"] = kind
	}
	setSubmodelPayloads(root, r)

	if err := querySubmodelSemanticID(ctx, q, r.ID, root); err != nil {
		return err
	}

	return nil
}

// setSubmodelPayloads copies the JSONB payload columns of a submodel row into
// the submodel map under their AAS JSON keys. The keys must be the property
// names of the AAS JSON schema: aas-core rejects any other key, derivation
// fails and the replica engine stops at that commit (the administration column
// is stored as administrative_information_payload, but its JSON key is
// "administration").
func setSubmodelPayloads(root map[string]any, r submodelRow) {
	setJSONBIfSet(root, "description", r.DescriptionPayload)
	setJSONBIfSet(root, "displayName", r.DisplayNamePayload)
	setJSONBIfSet(root, "administration", r.AdministrativeInformationPayload)
	setJSONBIfSet(root, "embeddedDataSpecifications", r.EmbeddedDataSpecificationPayload)
	setJSONBIfSet(root, "extensions", r.ExtensionsPayload)
	setJSONBIfSet(root, "qualifiers", r.QualifiersPayload)
	setJSONBIfSet(root, "supplementalSemanticIds", r.SupplementalSemanticIDsPayload)
}

func querySubmodelSemanticID(ctx context.Context, q pgq.Querier, submodelDBID int64, root map[string]any) error {
	semanticID, err := ReadSemanticID(ctx, q, "submodel_semantic_id_reference", submodelDBID)
	if err != nil {
		return fmt.Errorf("submodel: %w", err)
	}
	if semanticID != nil {
		root["semanticId"] = semanticID
	}
	return nil
}

// ReadSemanticID reads the semanticId of the submodel or element with
// database id id, as BaSyx Go's read path does: table is the reference table
// (…_semantic_id_reference), and BaSyx keeps the whole Reference twice,
// relationally in table and its _key table, and as JSON in table's _payload
// table. Only the JSON holds a referredSemanticId, so it wins, and the key
// tables are the fallback when there is none. The JSON and the reference
// row come in one query; a second query reads the keys, only without JSON.
//
// No semanticId at all, or a reference row without keys, is nil. Any other
// error stops the derivation: an entity published without the semanticId it
// has would be a wrong event, and inside the replica transaction the failed
// query has aborted the transaction anyway.
//
// The bridge's startup scan (postgres/scanner) reads a BasicEventElement's
// semanticId through this function too, so scan and stream agree on it by
// construction.
func ReadSemanticID(ctx context.Context, q pgq.Querier, table string, id int64) (map[string]any, error) {
	var payload *string
	var refType *int
	err := q.QueryRow(ctx, fmt.Sprintf(`
		SELECT
			(SELECT parent_reference_payload::text FROM %[1]s_payload WHERE reference_id = $1 LIMIT 1),
			(SELECT type FROM %[1]s WHERE id = $1)
	`, table), id).Scan(&payload, &refType)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query semanticId: %w", err)
	}
	if ref, err := referenceFromPayload(payload); err != nil || ref != nil {
		return ref, err
	}
	if refType == nil {
		return nil, nil
	}
	keys, err := queryContextRefKeys(ctx, q, table+"_key", id)
	if err != nil {
		return nil, fmt.Errorf("query semanticId keys: %w", err)
	}
	// A Reference needs at least one key.
	if len(keys) == 0 {
		return nil, nil
	}
	refTypeName, err := referenceTypeName(*refType)
	if err != nil {
		return nil, fmt.Errorf("semanticId: %w", err)
	}
	return map[string]any{"type": refTypeName, "keys": keys}, nil
}

// referenceFromPayload decodes a reference's JSON payload column. NULL, JSON
// null and a Reference without keys ({} is BaSyx' COALESCE default) are
// absent, so the caller falls back to the key tables. JSON that does not
// decode is an error, as in BaSyx' ParseReferenceJSON.
func referenceFromPayload(payload *string) (map[string]any, error) {
	if payload == nil || *payload == "" {
		return nil, nil
	}
	var ref map[string]any
	if err := json.Unmarshal([]byte(*payload), &ref); err != nil {
		return nil, fmt.Errorf("decode semanticId payload: %w", err)
	}
	if keys, _ := ref["keys"].([]any); len(keys) == 0 {
		return nil, nil
	}
	return ref, nil
}

func queryContextRefKeys(ctx context.Context, q pgq.Querier, table string, refID int64) ([]any, error) {
	rows, err := q.Query(ctx, fmt.Sprintf(`
		SELECT type, value FROM %s WHERE reference_id = $1 ORDER BY position
	`, table), refID)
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

func querySubmodelElements(ctx context.Context, q pgq.Querier, smID string, root map[string]any) error {
	// position is ordered by, not selected: nothing here reads its value, and
	// selecting it only invited scanning a nullable column for no reason.
	rows, err := q.Query(ctx, `
		SELECT se.id, se.id_short, se.category, se.model_type
		FROM submodel_element se
		WHERE se.submodel_id = (SELECT id FROM submodel WHERE submodel_identifier = $1)
		  AND se.parent_sme_id IS NULL
		ORDER BY se.position
	`, smID)
	if err != nil {
		return fmt.Errorf("query submodel elements: %w", err)
	}
	list, err := collectElementRows(rows)
	if err != nil {
		return fmt.Errorf("scan submodel elements: %w", err)
	}
	var elements []any
	for _, r := range list {
		elem, err := buildElementMap(ctx, q, r.id, r.modelType, deref(r.idShort), deref(r.category))
		if err != nil {
			return fmt.Errorf("build submodel element %d: %w", r.id, err)
		}
		elements = append(elements, elem)
	}

	if len(elements) > 0 {
		root["submodelElements"] = elements
	}
	return nil
}

// deref reads an optional text column, mapping SQL NULL to "". BaSyx Go leaves
// the id_short and category columns of both submodel and submodel_element
// nullable, and callers here treat "" and NULL alike as "attribute absent" —
// both are optional in AAS, and the columns are never written with a
// meaningful empty string.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func buildElementMap(ctx context.Context, q pgq.Querier, id int64, mt aastypes.ModelType, idShort, category string) (map[string]any, error) {
	elem := make(map[string]any)
	if idShort != "" {
		elem["idShort"] = idShort
	}
	if category != "" {
		elem["category"] = category
	}

	var detailErr error
	switch mt {
	case aastypes.ModelTypeProperty:
		elem["modelType"] = "Property"
		detailErr = fillPropertyElement(ctx, q, id, elem)
	case aastypes.ModelTypeMultiLanguageProperty:
		elem["modelType"] = "MultiLanguageProperty"
		detailErr = fillMultiLanguageProperty(ctx, q, id, elem)
	case aastypes.ModelTypeRange:
		elem["modelType"] = "Range"
		detailErr = fillRangeElement(ctx, q, id, elem)
	case aastypes.ModelTypeFile:
		elem["modelType"] = "File"
		detailErr = fillFileElement(ctx, q, id, elem)
	case aastypes.ModelTypeBlob:
		elem["modelType"] = "Blob"
		detailErr = fillBlobElement(ctx, q, id, elem)
	case aastypes.ModelTypeReferenceElement:
		elem["modelType"] = "ReferenceElement"
		detailErr = fillReferenceElement(ctx, q, id, elem)
	case aastypes.ModelTypeRelationshipElement:
		elem["modelType"] = "RelationshipElement"
		detailErr = fillJSONBRelElement(ctx, q, id, elem, "relationship_element")
	case aastypes.ModelTypeAnnotatedRelationshipElement:
		elem["modelType"] = "AnnotatedRelationshipElement"
		detailErr = fillAnnotatedRelElement(ctx, q, id, elem)
	case aastypes.ModelTypeEntity:
		elem["modelType"] = "Entity"
		detailErr = fillEntityElement(ctx, q, id, elem)
	case aastypes.ModelTypeBasicEventElement:
		elem["modelType"] = "BasicEventElement"
		detailErr = fillBasicEventElement(ctx, q, id, elem)
	case aastypes.ModelTypeOperation:
		elem["modelType"] = "Operation"
		detailErr = fillOperationElement(ctx, q, id, elem)
	case aastypes.ModelTypeCapability:
		elem["modelType"] = "Capability"
	case aastypes.ModelTypeSubmodelElementCollection:
		elem["modelType"] = "SubmodelElementCollection"
		detailErr = fillSubmodelElementCollection(ctx, q, id, elem)
	case aastypes.ModelTypeSubmodelElementList:
		elem["modelType"] = "SubmodelElementList"
		detailErr = fillSubmodelElementList(ctx, q, id, elem)
	default:
		return nil, fmt.Errorf("unknown model_type %d for sme id %d", mt, id)
	}
	if detailErr != nil {
		return nil, detailErr
	}

	if err := fillElementPayload(ctx, q, id, elem); err != nil {
		return nil, err
	}
	return elem, nil
}

// fillElementPayload adds an element's JSONB payload attributes and its
// semanticId. A missing row means the attributes are absent; any other error
// is returned, so the element is not published without attributes it has.
// The payload and the semanticId are in separate tables, so a missing payload
// row does not skip the semanticId.
func fillElementPayload(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT description_payload, displayname_payload, extensions_payload,
			embedded_data_specification_payload, qualifiers_payload,
			supplemental_semantic_ids_payload
		FROM submodel_element_payload
		WHERE submodel_element_id = $1
	`, id)

	// BaSyx Go writes [] for no supplementalSemanticIds; setJSONBIfSet omits it.
	var description, displayName, extensions, embeddedDataSpecs, qualifiers, supplemental *string
	switch err := row.Scan(&description, &displayName, &extensions, &embeddedDataSpecs, &qualifiers, &supplemental); {
	case err == nil:
		setJSONBIfSet(elem, "description", description)
		setJSONBIfSet(elem, "displayName", displayName)
		setJSONBIfSet(elem, "extensions", extensions)
		setJSONBIfSet(elem, "embeddedDataSpecifications", embeddedDataSpecs)
		setJSONBIfSet(elem, "qualifiers", qualifiers)
		setJSONBIfSet(elem, "supplementalSemanticIds", supplemental)
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("query element %d payload: %w", id, err)
	}

	semanticID, err := ReadSemanticID(ctx, q, "submodel_element_semantic_id_reference", id)
	if err != nil {
		return fmt.Errorf("element %d: %w", id, err)
	}
	if semanticID != nil {
		elem["semanticId"] = semanticID
	}
	return nil
}

// temporalAsText reads a TIME, DATE or TIMESTAMPTZ column as the lexical
// value BaSyx Go's REST API returns for it. It is BaSyx' own read expression
// (basyx-go-components, submodel_element_value_expression.go,
// temporalColumnAsText): to_json gives the ISO 8601 form (2024-01-01T08:00:00+00:00,
// 10:00:00.5), which is a valid xs:dateTime / xs:time, unlike ::text
// (2024-01-01 08:00:00+00, 10:00:00.500000). Scanning the column itself into
// a string fails: pgx reads these types in binary format, and a single date
// stopped the replica engine. The offset of a TIMESTAMPTZ follows the session
// time zone, which the replica pool pins to UTC (replica.OpenPool), so the
// event always carries +00:00. REST follows the time zone of BaSyx' own
// session (basyx-go-components v1.1.5: postgres.timezone, configuration.go
// and postgres_dsn.go; unset, the server's default).
// Both denote the same instant, only the offset can differ.
// From schema v1.2.4 on, Property and Range keep temporal values verbatim in
// their text columns (temporalText), so the session time zone matters only for
// the typed columns of older schemas and for the BasicEventElement's
// last_update, which v1.2.4 keeps.
func temporalAsText(column string) string {
	return `trim(both '"' from to_json(` + column + `)::text)`
}

func fillPropertyElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	storage, err := temporalStorageFrom(ctx)
	if err != nil {
		return fmt.Errorf("element %d: %w", id, err)
	}
	row := q.QueryRow(ctx, `
		SELECT value_type, value_text, value_num::text, value_bool,
			`+propertyTemporalColumns(storage)+`
		FROM property_element WHERE id = $1
	`, id)

	var valueType int
	var valueText, valueTime, valueDate, valueDatetime *string
	// value_num is cast in SQL rather than scanned into a float64 and formatted
	// here. Two reasons, and both produced wrong events:
	//
	//   - value_num is `numeric`, an exact decimal. float64 is not, so a value
	//     with more precision than a float64 carries came back altered.
	//   - Go's default float formatting switches to scientific notation above
	//     ~1e6, so 1000001 was rendered "1.000001e+06" — which is not a
	//     lexically valid xs:long, xs:int or xs:integer. BaSyx Go's own REST API
	//     returns "1000001" for the same element, so the divergence was the
	//     adapter's alone, and a spec-conformant consumer had to reject the
	//     event. Found by the commit-to-broker latency run, whose probe writes
	//     values above 1e6.
	//
	// PostgreSQL's own numeric text output is exact and plain-decimal, which is
	// valid for every xsd numeric type including the floating-point ones.
	var valueNum *string
	var valueBool *bool
	if err := row.Scan(&valueType, &valueText, &valueNum, &valueBool,
		&valueTime, &valueDate, &valueDatetime); err != nil {
		return err
	}

	vt, err := xsdTypeName(valueType)
	if err != nil {
		return fmt.Errorf("element %d valueType: %w", id, err)
	}
	elem["valueType"] = vt
	setIfNotNil(elem, "value", coalesceStr(valueText, valueNum, formatBool(valueBool), valueTime, valueDate, valueDatetime))
	return fillValueID(ctx, q, "property_element_payload", "property_element_id", id, elem)
}

// fillValueID reads a Property's or MultiLanguageProperty's valueId. BaSyx Go
// keeps it apart from the value, in the value_id_payload column of a payload
// table, as a JSON array of at most one Reference (default '[]') or, in older
// rows, as the Reference object itself. It reads the first array element, as
// its own getSingleReference does. A missing row or an empty payload means
// no valueId.
func fillValueID(ctx context.Context, q pgq.Querier, table, keyColumn string, id int64, elem map[string]any) error {
	var payload *string
	err := q.QueryRow(ctx, fmt.Sprintf(`
		SELECT value_id_payload FROM %s WHERE %s = $1
	`, table, keyColumn), id).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("query element %d valueId: %w", id, err)
	}
	val, ok := jsonbValue(payload)
	if !ok {
		return nil
	}
	if list, isList := val.([]any); isList {
		val = list[0]
	}
	if ref, isRef := val.(map[string]any); isRef && len(ref) > 0 {
		elem["valueId"] = ref
	}
	return nil
}

func fillMultiLanguageProperty(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	rows, err := q.Query(ctx, `
		SELECT language, text FROM multilanguage_property_value
		WHERE submodel_element_id = $1 ORDER BY id
	`, id)
	if err != nil {
		return err
	}
	defer rows.Close()

	var values []any
	for rows.Next() {
		var lang, text string
		if err := rows.Scan(&lang, &text); err != nil {
			return fmt.Errorf("scan language value of element %d: %w", id, err)
		}
		values = append(values, map[string]any{"language": lang, "text": text})
	}
	// Skipping a failed row published the property with one language fewer.
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read language values of element %d: %w", id, err)
	}
	if len(values) > 0 {
		elem["value"] = values
	}
	return fillValueID(ctx, q, "multilanguage_property_payload", "submodel_element_id", id, elem)
}

func fillRangeElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	storage, err := temporalStorageFrom(ctx)
	if err != nil {
		return fmt.Errorf("element %d: %w", id, err)
	}
	row := q.QueryRow(ctx, `
		SELECT value_type, min_text, min_num::text,
			`+rangeTemporalColumns(storage, "min")+`,
			max_text, max_num::text,
			`+rangeTemporalColumns(storage, "max")+`
		FROM range_element WHERE id = $1
	`, id)

	var valueType int
	var minText, maxText, minTime, maxTime, minDate, maxDate, minDatetime, maxDatetime *string
	// Cast in SQL rather than formatted here — same exactness and
	// scientific-notation defects as in fillPropertyElement, see there.
	var minNum, maxNum *string
	if err := row.Scan(&valueType, &minText, &minNum, &minTime, &minDate, &minDatetime,
		&maxText, &maxNum, &maxTime, &maxDate, &maxDatetime); err != nil {
		return err
	}

	vt, err := xsdTypeName(valueType)
	if err != nil {
		return fmt.Errorf("element %d valueType: %w", id, err)
	}
	elem["valueType"] = vt
	// BaSyx omits an empty min or max (buildRange: valueRow.Min != ""), so
	// "" counts as absent here too.
	setIfNotEmpty(elem, "min", deref(coalesceStr(minText, minNum, minTime, minDate, minDatetime)))
	setIfNotEmpty(elem, "max", deref(coalesceStr(maxText, maxNum, maxTime, maxDate, maxDatetime)))
	return nil
}

func fillFileElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `SELECT content_type, value FROM file_element WHERE id = $1`, id)
	var contentType, value *string
	if err := row.Scan(&contentType, &value); err != nil {
		return err
	}
	setIfNotNil(elem, "contentType", contentType)
	setIfNotNil(elem, "value", value)
	return nil
}

func fillBlobElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `SELECT content_type, value FROM blob_element WHERE id = $1`, id)
	var contentType *string // nullable
	var value []byte
	if err := row.Scan(&contentType, &value); err != nil {
		return err
	}
	if contentType != nil {
		elem["contentType"] = *contentType
	}
	if v := blobValue(value); v != "" {
		elem["value"] = v
	}
	return nil
}

// blobValue returns a Blob's value as the base64 string of the AAS JSON
// serialisation. BaSyx Go writes the base64 text of the value into the bytea
// column, not the decoded bytes, and its read path (buildBlob) decodes that
// text with a padding-tolerant base64url/base64 decoder, falling back to the
// stored bytes themselves. Encoding the column again published the value
// base64-encoded twice.
func blobValue(stored []byte) string {
	if len(stored) == 0 {
		return ""
	}
	if decoded, ok := decodeBase64Lenient(string(stored)); ok {
		if len(decoded) == 0 {
			return ""
		}
		return base64.StdEncoding.EncodeToString(decoded)
	}
	return base64.StdEncoding.EncodeToString(stored)
}

// decodeBase64Lenient mirrors BaSyx' common.Decode: it accepts base64url or
// standard base64, with or without padding.
func decodeBase64Lenient(s string) ([]byte, bool) {
	std := strings.NewReplacer("-", "+", "_", "/").Replace(strings.TrimSpace(s))
	switch len(std) % 4 {
	case 2:
		std += "=="
	case 3:
		std += "="
	}
	b, err := base64.StdEncoding.DecodeString(std)
	return b, err == nil
}

func fillReferenceElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `SELECT value FROM reference_element WHERE id = $1`, id)
	var value *string
	if err := row.Scan(&value); err != nil {
		return err
	}
	setJSONBIfSet(elem, "value", value)
	return nil
}

func fillJSONBRelElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any, table string) error {
	row := q.QueryRow(ctx, fmt.Sprintf(`
		SELECT first, second FROM %s WHERE id = $1
	`, table), id)

	var first, second *string
	if err := row.Scan(&first, &second); err != nil {
		return err
	}
	setJSONBIfSet(elem, "first", first)
	setJSONBIfSet(elem, "second", second)
	return nil
}

// fillAnnotatedRelElement reads first and second like a RelationshipElement,
// and the annotations, which BaSyx Go stores as child submodel_element rows
// (getChildElements, setAnnotatedRelationshipChildren).
func fillAnnotatedRelElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	if err := fillJSONBRelElement(ctx, q, id, elem, "annotated_relationship_element"); err != nil {
		return err
	}
	annotations, err := queryChildElements(ctx, q, id)
	if err != nil {
		return fmt.Errorf("read annotations of element %d: %w", id, err)
	}
	if len(annotations) > 0 {
		elem["annotations"] = annotations
	}
	return nil
}

func fillEntityElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT entity_type, global_asset_id, specific_asset_ids
		FROM entity_element WHERE id = $1
	`, id)

	var entityType int
	var globalAssetID *string
	var specificAssetIDs *string
	if err := row.Scan(&entityType, &globalAssetID, &specificAssetIDs); err != nil {
		return err
	}

	et, err := entityTypeName(entityType)
	if err != nil {
		return fmt.Errorf("element %d entityType: %w", id, err)
	}
	elem["entityType"] = et
	setIfNotNil(elem, "globalAssetId", globalAssetID)
	setJSONBIfSet(elem, "specificAssetIds", specificAssetIDs)

	// Statements are child submodel_element rows of the entity, as BaSyx Go
	// stores and reads them (getChildElements, setEntityChildren).
	statements, err := queryChildElements(ctx, q, id)
	if err != nil {
		return fmt.Errorf("read statements of entity %d: %w", id, err)
	}
	if len(statements) > 0 {
		elem["statements"] = statements
	}
	return nil
}

func fillBasicEventElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	// BaSyx Go's read path puts last_update (TIMESTAMPTZ), min_interval and
	// max_interval (INTERVAL) as raw columns into jsonb_build_object
	// (submodel_element_value_expression.go), so REST returns their to_json
	// text; temporalAsText is that expression. For an INTERVAL the text
	// follows the session's IntervalStyle, which the replica pool pins to
	// PostgreSQL's default (replica.OpenPool): "00:00:01", not the xs:duration
	// "PT1S" the client wrote. That is BaSyx' own answer, and the event matches
	// it rather than correcting it.
	row := q.QueryRow(ctx, `
		SELECT observed, direction, state, message_topic, message_broker,
			`+temporalAsText("last_update")+`, `+temporalAsText("min_interval")+`, `+temporalAsText("max_interval")+`
		FROM basic_event_element WHERE id = $1
	`, id)

	var observed, messageBroker *string
	var direction, state int
	var messageTopic, lastUpdate, minInterval, maxInterval *string
	if err := row.Scan(&observed, &direction, &state, &messageTopic, &messageBroker,
		&lastUpdate, &minInterval, &maxInterval); err != nil {
		return err
	}

	setJSONBIfSet(elem, "observed", observed)
	dir, err := basicEventDirectionName(direction)
	if err != nil {
		return fmt.Errorf("element %d direction: %w", id, err)
	}
	st, err := basicEventStateName(state)
	if err != nil {
		return fmt.Errorf("element %d state: %w", id, err)
	}
	elem["direction"] = dir
	elem["state"] = st
	setIfNotNil(elem, "messageTopic", messageTopic)
	setJSONBIfSet(elem, "messageBroker", messageBroker)
	setIfNotNil(elem, "lastUpdate", lastUpdate)
	setIfNotNil(elem, "minInterval", minInterval)
	setIfNotNil(elem, "maxInterval", maxInterval)
	return nil
}

func fillOperationElement(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT input_variables, output_variables, inoutput_variables
		FROM operation_element WHERE id = $1
	`, id)

	var input, output, inoutput *string
	if err := row.Scan(&input, &output, &inoutput); err != nil {
		return err
	}
	setJSONBIfSet(elem, "inputVariables", input)
	setJSONBIfSet(elem, "outputVariables", output)
	setJSONBIfSet(elem, "inoutputVariables", inoutput)
	return nil
}

func fillSubmodelElementList(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	row := q.QueryRow(ctx, `
		SELECT order_relevant, type_value_list_element, value_type_list_element, semantic_id_list_element
		FROM submodel_element_list WHERE id = $1
	`, id)

	// order_relevant and value_type_list_element are nullable columns, so they
	// must be scanned into pointers — a NULL scanned into a non-pointer errors
	// out and stops the replica engine at that commit.
	var orderRelevant *bool
	var typeVal int
	var valueTypeVal *int
	var semanticIDList *string
	if err := row.Scan(&orderRelevant, &typeVal, &valueTypeVal, &semanticIDList); err != nil {
		return err
	}

	// Emit orderRelevant whenever the column is set so an explicit false is
	// preserved (the spec default is true, so omitting it would flip false→true).
	if orderRelevant != nil {
		elem["orderRelevant"] = *orderRelevant
	}
	// typeValueListElement is an AASSubmodelElements literal, not an xsd type.
	tv, err := aasSubmodelElementsTypeName(typeVal)
	if err != nil {
		return fmt.Errorf("element %d typeValueListElement: %w", id, err)
	}
	elem["typeValueListElement"] = tv
	if valueTypeVal != nil {
		vt, err := xsdTypeName(*valueTypeVal)
		if err != nil {
			return fmt.Errorf("element %d valueTypeListElement: %w", id, err)
		}
		elem["valueTypeListElement"] = vt
	}
	setJSONBIfSet(elem, "semanticIdListElement", semanticIDList)

	// A SubmodelElementList's contents live in child submodel_element rows, the
	// same as a SubmodelElementCollection.
	children, err := queryChildElements(ctx, q, id)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		elem["value"] = children
	}
	return nil
}

func fillSubmodelElementCollection(ctx context.Context, q pgq.Querier, id int64, elem map[string]any) error {
	children, err := queryChildElements(ctx, q, id)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		elem["value"] = children
	}
	return nil
}

// elementRow is one submodel_element row as the element queries select it.
type elementRow struct {
	id                int64
	idShort, category *string // nullable
	modelType         aastypes.ModelType
}

// collectElementRows reads every row and closes rows before the caller
// recurses into the elements. The recursion queries again, and on a single
// connection — the replica transaction's — a second query while rows is
// still open fails with "conn busy"; only a pool hid that.
func collectElementRows(rows pgx.Rows) ([]elementRow, error) {
	defer rows.Close()
	var out []elementRow
	for rows.Next() {
		var r elementRow
		var mt int
		if err := rows.Scan(&r.id, &r.idShort, &r.category, &mt); err != nil {
			return nil, err
		}
		r.modelType = aastypes.ModelType(mt)
		out = append(out, r)
	}
	return out, rows.Err()
}

func queryChildElements(ctx context.Context, q pgq.Querier, parentID int64) ([]any, error) {
	rows, err := q.Query(ctx, `
		SELECT se.id, se.id_short, se.category, se.model_type
		FROM submodel_element se
		WHERE se.parent_sme_id = $1
		ORDER BY se.position
	`, parentID)
	if err != nil {
		return nil, err
	}
	list, err := collectElementRows(rows)
	if err != nil {
		return nil, fmt.Errorf("scan child elements: %w", err)
	}
	var children []any
	for _, r := range list {
		elem, err := buildElementMap(ctx, q, r.id, r.modelType, deref(r.idShort), deref(r.category))
		if err != nil {
			return nil, fmt.Errorf("build child element %d: %w", r.id, err)
		}
		children = append(children, elem)
	}
	return children, nil
}

// readSubmodelElement reconstructs a single SubmodelElement (and, for
// structural types, its children) by its submodel_element.id, reusing
// buildElementMap — the same per-element assembly readFullSubmodel already
// uses when walking a submodel's element tree.
func readSubmodelElement(ctx context.Context, q pgq.Querier, id string) (aastypes.ISubmodelElement, error) {
	elemMap, err := assembleSubmodelElementMap(ctx, q, id)
	if err != nil {
		return nil, err
	}
	return jsonization.SubmodelElementFromJsonable(elemMap)
}

func assembleSubmodelElementMap(ctx context.Context, q pgq.Querier, id string) (map[string]any, error) {
	numericID, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse submodel_element id %q: %w", id, err)
	}

	row := q.QueryRow(ctx, `
		SELECT id_short, category, model_type FROM submodel_element WHERE id = $1
	`, numericID)

	// Pointers: id_short and category are nullable, and a NULL scanned into
	// a non-pointer fails the read, which stops the replica engine at that
	// commit.
	var idShort, category *string
	var modelType int
	if err := row.Scan(&idShort, &category, &modelType); err != nil {
		return nil, fmt.Errorf("query submodel_element %d: %w", numericID, err)
	}

	return buildElementMap(ctx, q, numericID, aastypes.ModelType(modelType), deref(idShort), deref(category))
}

// querySMEOwner resolves a submodel_element.id to its owning submodel's
// business identifier and its root element's id (root_sme_id, which BaSyx Go
// sets to the element's own id for a top-level element). The submodel is
// left-joined: submodelID is "" when the element row exists but its submodel
// row does not, so that case is not mistaken for a missing element.
// submodel_identifier is NOT NULL, so "" means no submodel row.
func querySMEOwner(ctx context.Context, q pgq.Querier, smeID string) (submodelID, rootID string, err error) {
	id, err := strconv.ParseInt(smeID, 10, 64)
	if err != nil {
		return "", "", fmt.Errorf("parse submodel_element id %q: %w", smeID, err)
	}

	// root_sme_id is nullable; NULL means the element is its own root. BaSyx
	// Go's own resolver reads it with the same COALESCE.
	row := q.QueryRow(ctx, `
		SELECT s.submodel_identifier, COALESCE(se.root_sme_id, se.id)
		FROM submodel_element se
		LEFT JOIN submodel s ON s.id = se.submodel_id
		WHERE se.id = $1
	`, id)

	var smIdentifier *string
	var rootIDNum int64
	if err := row.Scan(&smIdentifier, &rootIDNum); err != nil {
		return "", "", fmt.Errorf("resolve submodel_element %d owner: %w", id, err)
	}
	return deref(smIdentifier), strconv.FormatInt(rootIDNum, 10), nil
}

// querySubmodelIdentifier resolves a submodel surrogate id to its business
// identifier.
func querySubmodelIdentifier(ctx context.Context, q pgq.Querier, surrogateID string) (string, error) {
	id, err := strconv.ParseInt(surrogateID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse submodel id %q: %w", surrogateID, err)
	}

	var submodelID string
	if err := q.QueryRow(ctx,
		`SELECT submodel_identifier FROM submodel WHERE id = $1`, id,
	).Scan(&submodelID); err != nil {
		return "", fmt.Errorf("resolve submodel %d identifier: %w", id, err)
	}
	return submodelID, nil
}

// enumLiteral maps a BaSyx-Go integer enum column to its spec literal via
// the SDK's own table, rather than a hand-written switch that can silently
// desync from it. BaSyx Go stores these integers only from parsed
// SDK objects, so a value the SDK does not know means hand-edited data or
// SDKs whose enums differ. That stops the derivation instead of falling back
// to a valid-looking literal, as for asset_kind in the aas package.
func enumLiteral[E ~int](enum string, v int, toString func(E) (string, bool)) (string, error) {
	if s, ok := toString(E(v)); ok {
		return s, nil
	}
	return "", fmt.Errorf("unknown %s value %d", enum, v)
}

// modellingKindName maps the BaSyx-Go integer modelling kind.
func modellingKindName(kind int) (string, error) {
	return enumLiteral("ModellingKind", kind, stringification.ModellingKindToString)
}

// entityTypeName maps the BaSyx-Go integer entity_type.
func entityTypeName(t int) (string, error) {
	return enumLiteral("EntityType", t, stringification.EntityTypeToString)
}

// basicEventDirectionName maps the BaSyx-Go integer direction.
func basicEventDirectionName(d int) (string, error) {
	return enumLiteral("Direction", d, stringification.DirectionToString)
}

// basicEventStateName maps the BaSyx-Go integer state.
func basicEventStateName(s int) (string, error) {
	return enumLiteral("StateOfEvent", s, stringification.StateOfEventToString)
}

// referenceTypeName maps the BaSyx-Go integer reference `type`.
func referenceTypeName(t int) (string, error) {
	return enumLiteral("ReferenceTypes", t, stringification.ReferenceTypesToString)
}

// keyTypeName maps the BaSyx-Go integer reference key `type`, persisted as
// int(aastypes.KeyTypes).
func keyTypeName(t int) (string, error) {
	return enumLiteral("KeyTypes", t, stringification.KeyTypesToString)
}

// xsdTypeName maps the BaSyx-Go integer `value_type` to the spec xsd string.
// BaSyx Go persists it as int(aastypes.DataTypeDefXSD) (0-based iota).
func xsdTypeName(valueType int) (string, error) {
	return enumLiteral("DataTypeDefXSD", valueType, stringification.DataTypeDefXSDToString)
}

// aasSubmodelElementsTypeName maps the BaSyx-Go integer
// `type_value_list_element` to the element-type literal of
// typeValueListElement. BaSyx Go stores it as int(aastypes.AASSubmodelElements)
// (0-based iota); it is NOT an xsd type.
func aasSubmodelElementsTypeName(t int) (string, error) {
	return enumLiteral("AASSubmodelElements", t, stringification.AASSubmodelElementsToString)
}

func setIfNotEmpty(m map[string]any, key, val string) {
	if val != "" {
		m[key] = val
	}
}

func setIfNotNil(m map[string]any, key string, val *string) {
	if val != nil {
		m[key] = *val
	}
}

// setJSONBIfSet sets m[key] to the JSON payload of a JSONB column unless the
// payload is absent. BaSyx Go stores an absent optional attribute not only as
// NULL but also as JSON null, {} or [] (an empty semanticIdListElement, an
// element without description or qualifiers), and its REST API omits all of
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

func coalesceStr(ptrs ...*string) *string {
	for _, p := range ptrs {
		if p != nil {
			return p
		}
	}
	return nil
}

func formatBool(b *bool) *string {
	if b == nil {
		return nil
	}
	s := fmt.Sprintf("%t", *b)
	return &s
}
