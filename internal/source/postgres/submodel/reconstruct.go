package submodel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5/pgxpool"
)

func readFullSubmodel(ctx context.Context, pool *pgxpool.Pool, smID string, overlay *walOverlay) (aastypes.ISubmodel, error) {
	smMap, err := assembleSubmodelMap(ctx, pool, smID, overlay)
	if err != nil {
		return nil, err
	}
	return jsonization.SubmodelFromJsonable(smMap)
}

func assembleSubmodelMap(ctx context.Context, pool *pgxpool.Pool, smID string, overlay *walOverlay) (map[string]any, error) {
	root := make(map[string]any)
	root["modelType"] = "Submodel"
	root["id"] = smID

	if err := queryCoreSubmodel(ctx, pool, smID, root); err != nil {
		return nil, err
	}
	if err := querySubmodelElements(ctx, pool, smID, root, overlay); err != nil {
		return nil, err
	}

	return root, nil
}

type submodelRow struct {
	ID int64
	// Pointers: submodel.id_short, .category and .kind are all nullable in
	// base.sql, exactly like their submodel_element counterparts. This
	// path fails more quietly than the element one — handleInsert/handleUpdate
	// catch a readFullSubmodel error and emit an id-only stub — so a plain
	// string here strips the content out of every event instead of crashing.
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

func queryCoreSubmodel(ctx context.Context, pool *pgxpool.Pool, smID string, root map[string]any) error {
	row := pool.QueryRow(ctx, `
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
	// A NULL kind is omitted rather than defaulted: modellingKindName maps
	// anything unknown to "Instance", and inventing a value the database does
	// not hold would be a worse answer than leaving the optional attribute out.
	if r.Kind != nil {
		setIfSet(root, "kind", modellingKindName(*r.Kind))
	}
	setJSONBIfSet(root, "description", r.DescriptionPayload)
	setJSONBIfSet(root, "displayName", r.DisplayNamePayload)
	setJSONBIfSet(root, "administrativeInformation", r.AdministrativeInformationPayload)
	setJSONBIfSet(root, "embeddedDataSpecifications", r.EmbeddedDataSpecificationPayload)
	setJSONBIfSet(root, "extensions", r.ExtensionsPayload)
	setJSONBIfSet(root, "qualifiers", r.QualifiersPayload)
	setJSONBIfSet(root, "supplementalSemanticIds", r.SupplementalSemanticIDsPayload)

	if err := querySubmodelSemanticID(ctx, pool, r.ID, root); err != nil {
		return err
	}

	return nil
}

func querySubmodelSemanticID(ctx context.Context, pool *pgxpool.Pool, submodelDBID int64, root map[string]any) error {
	row := pool.QueryRow(ctx, `
		SELECT type FROM submodel_semantic_id_reference WHERE id = $1
	`, submodelDBID)

	var refType int
	if err := row.Scan(&refType); err != nil {
		return nil
	}

	keys, err := queryContextRefKeys(ctx, pool, "submodel_semantic_id_reference_key", submodelDBID)
	if err != nil {
		return err
	}
	ref := map[string]any{"type": referenceTypeName(refType), "keys": keys}
	root["semanticId"] = ref
	return nil
}

func queryContextRefKeys(ctx context.Context, pool *pgxpool.Pool, table string, refID int64) ([]any, error) {
	rows, err := pool.Query(ctx, fmt.Sprintf(`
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
		keys = append(keys, map[string]any{"type": keyTypeName(kt), "value": val})
	}
	return keys, nil
}

func querySubmodelElements(ctx context.Context, pool *pgxpool.Pool, smID string, root map[string]any, overlay *walOverlay) error {
	// position is ordered by, not selected: nothing here reads its value, and
	// selecting it only invited scanning a nullable column for no reason.
	rows, err := pool.Query(ctx, `
		SELECT se.id, se.id_short, se.category, se.model_type
		FROM submodel_element se
		WHERE se.submodel_id = (SELECT id FROM submodel WHERE submodel_identifier = $1)
		  AND se.parent_sme_id IS NULL
		ORDER BY se.position
	`, smID)
	if err != nil {
		return fmt.Errorf("query submodel elements: %w", err)
	}
	defer rows.Close()

	var elements []any
	for rows.Next() {
		var id int64
		// Pointers: id_short and category are nullable.
		var idShort, category *string
		var modelType int
		if err := rows.Scan(&id, &idShort, &category, &modelType); err != nil {
			return fmt.Errorf("scan submodel element: %w", err)
		}
		elem, err := buildElementMap(ctx, pool, id, aastypes.ModelType(modelType), deref(idShort), deref(category), overlay)
		if err != nil {
			return fmt.Errorf("build submodel element %d: %w", id, err)
		}
		if elem != nil {
			elements = append(elements, elem)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate submodel elements: %w", err)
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

func buildElementMap(ctx context.Context, pool *pgxpool.Pool, id int64, mt aastypes.ModelType, idShort, category string, overlay *walOverlay) (map[string]any, error) {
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
		detailErr = fillPropertyElement(ctx, pool, id, elem, overlay)
	case aastypes.ModelTypeMultiLanguageProperty:
		elem["modelType"] = "MultiLanguageProperty"
		detailErr = fillMultiLanguageProperty(ctx, pool, id, elem, overlay)
	case aastypes.ModelTypeRange:
		elem["modelType"] = "Range"
		detailErr = fillRangeElement(ctx, pool, id, elem, overlay)
	case aastypes.ModelTypeFile:
		elem["modelType"] = "File"
		detailErr = fillFileElement(ctx, pool, id, elem)
	case aastypes.ModelTypeBlob:
		elem["modelType"] = "Blob"
		detailErr = fillBlobElement(ctx, pool, id, elem)
	case aastypes.ModelTypeReferenceElement:
		elem["modelType"] = "ReferenceElement"
		detailErr = fillReferenceElement(ctx, pool, id, elem)
	case aastypes.ModelTypeRelationshipElement:
		elem["modelType"] = "RelationshipElement"
		detailErr = fillJSONBRelElement(ctx, pool, id, elem, "relationship_element")
	case aastypes.ModelTypeAnnotatedRelationshipElement:
		elem["modelType"] = "AnnotatedRelationshipElement"
		detailErr = fillJSONBRelElement(ctx, pool, id, elem, "annotated_relationship_element")
	case aastypes.ModelTypeEntity:
		elem["modelType"] = "Entity"
		detailErr = fillEntityElement(ctx, pool, id, elem)
	case aastypes.ModelTypeBasicEventElement:
		elem["modelType"] = "BasicEventElement"
		detailErr = fillBasicEventElement(ctx, pool, id, elem)
	case aastypes.ModelTypeOperation:
		elem["modelType"] = "Operation"
		detailErr = fillOperationElement(ctx, pool, id, elem)
	case aastypes.ModelTypeCapability:
		elem["modelType"] = "Capability"
	case aastypes.ModelTypeSubmodelElementCollection:
		elem["modelType"] = "SubmodelElementCollection"
		detailErr = fillSubmodelElementCollection(ctx, pool, id, elem, overlay)
	case aastypes.ModelTypeSubmodelElementList:
		elem["modelType"] = "SubmodelElementList"
		detailErr = fillSubmodelElementList(ctx, pool, id, elem, overlay)
	default:
		return nil, fmt.Errorf("unknown model_type %d for sme id %d", mt, id)
	}
	if detailErr != nil {
		return nil, detailErr
	}

	fillElementPayload(ctx, pool, id, elem)
	return elem, nil
}

func fillElementPayload(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) {
	row := pool.QueryRow(ctx, `
		SELECT description_payload, displayname_payload, extensions_payload,
			embedded_data_specification_payload, qualifiers_payload
		FROM submodel_element_payload
		WHERE submodel_element_id = $1
	`, id)

	var description, displayName, extensions, embeddedDataSpecs, qualifiers *string
	if err := row.Scan(&description, &displayName, &extensions, &embeddedDataSpecs, &qualifiers); err != nil {
		return
	}
	setJSONBIfSet(elem, "description", description)
	setJSONBIfSet(elem, "displayName", displayName)
	setJSONBIfSet(elem, "extensions", extensions)
	setJSONBIfSet(elem, "embeddedDataSpecifications", embeddedDataSpecs)
	setJSONBIfSet(elem, "qualifiers", qualifiers)

	var refType int
	if err := pool.QueryRow(ctx, `
		SELECT type FROM submodel_element_semantic_id_reference WHERE id = $1
	`, id).Scan(&refType); err != nil {
		return
	}
	keys, err := queryContextRefKeys(ctx, pool, "submodel_element_semantic_id_reference_key", id)
	if err != nil || len(keys) == 0 {
		return
	}
	elem["semanticId"] = map[string]any{"type": referenceTypeName(refType), "keys": keys}
}

func fillPropertyElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, overlay *walOverlay) error {
	row := pool.QueryRow(ctx, `
		SELECT value_type, value_text, value_num::text, value_bool,
			value_time, value_date, value_datetime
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

	// The read above gives the row as it is *now*, which under a following write
	// is not the row this commit produced. Where the commit's own WAL tuple
	// carries the column, it wins — it is pinned to the commit, the read is not.
	// See walvalues.go for why absence is read per column rather than uniformly.
	if wal := overlay.columns("property_element", id); wal != nil {
		valueText = overlayValue(wal, "value_text", valueText)
		valueNum = overlayValue(wal, "value_num", valueNum)
		valueBool = overlayBool(wal, "value_bool", valueBool)
		valueTime = overlayValue(wal, "value_time", valueTime)
		valueDate = overlayValue(wal, "value_date", valueDate)
		valueDatetime = overlayValue(wal, "value_datetime", valueDatetime)
	}

	elem["valueType"] = xsdTypeName(valueType)
	setIfNotNil(elem, "value", coalesceStr(valueText, valueNum, formatBool(valueBool), valueTime, valueDate, valueDatetime))
	return nil
}

func fillMultiLanguageProperty(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, overlay *walOverlay) error {
	// Unlike the single-row tables this is a replacement, not a column swap:
	// where the commit's own rows form a complete set, they *are* the value and
	// the read-back is skipped entirely. Where they do not, the read stands and
	// carries the race it always did — see walvalues.go.
	if walValues, ok := overlay.multiLanguageValues(id); ok {
		if len(walValues) > 0 {
			values := make([]any, 0, len(walValues))
			for _, v := range walValues {
				values = append(values, map[string]any{"language": v.language, "text": v.text})
			}
			elem["value"] = values
		}
		return nil
	}

	rows, err := pool.Query(ctx, `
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
			continue
		}
		values = append(values, map[string]any{"language": lang, "text": text})
	}
	if len(values) > 0 {
		elem["value"] = values
	}
	return nil
}

func fillRangeElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, overlay *walOverlay) error {
	row := pool.QueryRow(ctx, `
		SELECT value_type, min_text, min_num::text, min_time, min_date, min_datetime,
			max_text, max_num::text, max_time, max_date, max_datetime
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

	// Same overlay as fillPropertyElement, for the same reason: the read is not
	// pinned to the commit, the commit's own tuple is.
	if wal := overlay.columns("range_element", id); wal != nil {
		minText = overlayValue(wal, "min_text", minText)
		minNum = overlayValue(wal, "min_num", minNum)
		minTime = overlayValue(wal, "min_time", minTime)
		minDate = overlayValue(wal, "min_date", minDate)
		minDatetime = overlayValue(wal, "min_datetime", minDatetime)
		maxText = overlayValue(wal, "max_text", maxText)
		maxNum = overlayValue(wal, "max_num", maxNum)
		maxTime = overlayValue(wal, "max_time", maxTime)
		maxDate = overlayValue(wal, "max_date", maxDate)
		maxDatetime = overlayValue(wal, "max_datetime", maxDatetime)
	}

	elem["valueType"] = xsdTypeName(valueType)
	setIfNotNil(elem, "min", coalesceStr(minText, minNum, minTime, minDate, minDatetime))
	setIfNotNil(elem, "max", coalesceStr(maxText, maxNum, maxTime, maxDate, maxDatetime))
	return nil
}

func fillFileElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `SELECT content_type, value FROM file_element WHERE id = $1`, id)
	var contentType, value *string
	if err := row.Scan(&contentType, &value); err != nil {
		return err
	}
	setIfNotNil(elem, "contentType", contentType)
	setIfNotNil(elem, "value", value)
	return nil
}

func fillBlobElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `SELECT content_type, value FROM blob_element WHERE id = $1`, id)
	var contentType *string // nullable
	var value []byte
	if err := row.Scan(&contentType, &value); err != nil {
		return err
	}
	if contentType != nil {
		elem["contentType"] = *contentType
	}
	if len(value) > 0 {
		elem["value"] = base64.StdEncoding.EncodeToString(value)
	}
	return nil
}

func fillReferenceElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `SELECT value FROM reference_element WHERE id = $1`, id)
	var value *string
	if err := row.Scan(&value); err != nil {
		return err
	}
	if value != nil && *value != "" {
		var ref map[string]any
		if err := json.Unmarshal([]byte(*value), &ref); err == nil {
			elem["value"] = ref
		}
	}
	return nil
}

func fillJSONBRelElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, table string) error {
	row := pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT first, second FROM %s WHERE id = $1
	`, table), id)

	var first, second *string
	if err := row.Scan(&first, &second); err != nil {
		return err
	}
	if first != nil && *first != "" {
		var ref map[string]any
		if json.Unmarshal([]byte(*first), &ref) == nil {
			elem["first"] = ref
		}
	}
	if second != nil && *second != "" {
		var ref map[string]any
		if json.Unmarshal([]byte(*second), &ref) == nil {
			elem["second"] = ref
		}
	}
	return nil
}

func fillEntityElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `
		SELECT entity_type, global_asset_id, specific_asset_ids
		FROM entity_element WHERE id = $1
	`, id)

	var entityType int
	var globalAssetID *string
	var specificAssetIDs *string
	if err := row.Scan(&entityType, &globalAssetID, &specificAssetIDs); err != nil {
		return err
	}

	elem["entityType"] = entityTypeName(entityType)
	setIfNotNil(elem, "globalAssetId", globalAssetID)
	if specificAssetIDs != nil && *specificAssetIDs != "" {
		var ids []any
		if json.Unmarshal([]byte(*specificAssetIDs), &ids) == nil {
			elem["specificAssetIds"] = ids
		}
	}
	return nil
}

func fillBasicEventElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `
		SELECT observed, direction, state, message_topic, message_broker
		FROM basic_event_element WHERE id = $1
	`, id)

	var observed, messageBroker *string
	var direction, state int
	var messageTopic *string
	if err := row.Scan(&observed, &direction, &state, &messageTopic, &messageBroker); err != nil {
		return err
	}

	if observed != nil && *observed != "" {
		var ref map[string]any
		if json.Unmarshal([]byte(*observed), &ref) == nil {
			elem["observed"] = ref
		}
	}
	elem["direction"] = basicEventDirectionName(direction)
	elem["state"] = basicEventStateName(state)
	setIfNotNil(elem, "messageTopic", messageTopic)
	if messageBroker != nil && *messageBroker != "" {
		var broker map[string]any
		if json.Unmarshal([]byte(*messageBroker), &broker) == nil {
			elem["messageBroker"] = broker
		}
	}
	return nil
}

func fillOperationElement(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any) error {
	row := pool.QueryRow(ctx, `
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

func fillSubmodelElementList(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, overlay *walOverlay) error {
	row := pool.QueryRow(ctx, `
		SELECT order_relevant, type_value_list_element, value_type_list_element, semantic_id_list_element
		FROM submodel_element_list WHERE id = $1
	`, id)

	// order_relevant and value_type_list_element are nullable columns, so they
	// must be scanned into pointers — a NULL scanned into a non-pointer errors
	// out and drops the whole submodel into the id-only fallback.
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
	elem["typeValueListElement"] = aasSubmodelElementsTypeName(typeVal)
	if valueTypeVal != nil {
		elem["valueTypeListElement"] = xsdTypeName(*valueTypeVal)
	}
	if semanticIDList != nil && *semanticIDList != "" {
		var ref map[string]any
		if json.Unmarshal([]byte(*semanticIDList), &ref) == nil {
			elem["semanticIdListElement"] = ref
		}
	}

	// A SubmodelElementList's contents live in child submodel_element rows, the
	// same as a SubmodelElementCollection — without this the list was emitted empty.
	children, err := queryChildElements(ctx, pool, id, overlay)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		elem["value"] = children
	}
	return nil
}

func fillSubmodelElementCollection(ctx context.Context, pool *pgxpool.Pool, id int64, elem map[string]any, overlay *walOverlay) error {
	children, err := queryChildElements(ctx, pool, id, overlay)
	if err != nil {
		return err
	}
	if len(children) > 0 {
		elem["value"] = children
	}
	return nil
}

func queryChildElements(ctx context.Context, pool *pgxpool.Pool, parentID int64, overlay *walOverlay) ([]any, error) {
	rows, err := pool.Query(ctx, `
		SELECT se.id, se.id_short, se.category, se.model_type
		FROM submodel_element se
		WHERE se.parent_sme_id = $1
		ORDER BY se.position
	`, parentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var children []any
	for rows.Next() {
		var id int64
		// Pointers: id_short and category are nullable.
		var idShort, category *string
		var modelType int
		if err := rows.Scan(&id, &idShort, &category, &modelType); err != nil {
			return nil, fmt.Errorf("scan child element: %w", err)
		}
		elem, err := buildElementMap(ctx, pool, id, aastypes.ModelType(modelType), deref(idShort), deref(category), overlay)
		if err != nil {
			return nil, fmt.Errorf("build child element %d: %w", id, err)
		}
		if elem != nil {
			children = append(children, elem)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate child elements: %w", err)
	}
	return children, nil
}

// readSubmodelElement reconstructs a single SubmodelElement (and, for
// structural types, its children) by its submodel_element.id, reusing
// buildElementMap — the same per-element assembly readFullSubmodel already
// uses when walking a submodel's element tree.
func readSubmodelElement(ctx context.Context, pool *pgxpool.Pool, id string, overlay *walOverlay) (aastypes.ISubmodelElement, error) {
	elemMap, err := assembleSubmodelElementMap(ctx, pool, id, overlay)
	if err != nil {
		return nil, err
	}
	return jsonization.SubmodelElementFromJsonable(elemMap)
}

func assembleSubmodelElementMap(ctx context.Context, pool *pgxpool.Pool, id string, overlay *walOverlay) (map[string]any, error) {
	numericID, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse submodel_element id %q: %w", id, err)
	}

	row := pool.QueryRow(ctx, `
		SELECT id_short, category, model_type FROM submodel_element WHERE id = $1
	`, numericID)

	// Pointers: id_short and category are nullable. This is the query
	// the adapter runs for every WAL change, so a NULL here used to terminate
	// the stream and take the process down.
	var idShort, category *string
	var modelType int
	if err := row.Scan(&idShort, &category, &modelType); err != nil {
		return nil, fmt.Errorf("query submodel_element %d: %w", numericID, err)
	}

	return buildElementMap(ctx, pool, numericID, aastypes.ModelType(modelType), deref(idShort), deref(category), overlay)
}

// querySMEOwner resolves a submodel_element.id to its owning submodel's
// business identifier and its root element's id (root_sme_id, which BaSyx Go
// sets to the element's own id for a top-level element).
func querySMEOwner(ctx context.Context, pool *pgxpool.Pool, smeID string) (submodelID, rootID string, err error) {
	id, err := strconv.ParseInt(smeID, 10, 64)
	if err != nil {
		return "", "", fmt.Errorf("parse submodel_element id %q: %w", smeID, err)
	}

	// root_sme_id is nullable; NULL means the element is its own root. BaSyx
	// Go's own resolver reads it with the same COALESCE.
	row := pool.QueryRow(ctx, `
		SELECT s.submodel_identifier, COALESCE(se.root_sme_id, se.id)
		FROM submodel_element se
		JOIN submodel s ON s.id = se.submodel_id
		WHERE se.id = $1
	`, id)

	var rootIDNum int64
	if err := row.Scan(&submodelID, &rootIDNum); err != nil {
		return "", "", fmt.Errorf("resolve submodel_element %d owner: %w", id, err)
	}
	return submodelID, strconv.FormatInt(rootIDNum, 10), nil
}

// querySubmodelIdentifier resolves a submodel surrogate id to its business
// identifier.
func querySubmodelIdentifier(ctx context.Context, pool *pgxpool.Pool, surrogateID string) (string, error) {
	id, err := strconv.ParseInt(surrogateID, 10, 64)
	if err != nil {
		return "", fmt.Errorf("parse submodel id %q: %w", surrogateID, err)
	}

	var submodelID string
	if err := pool.QueryRow(ctx,
		`SELECT submodel_identifier FROM submodel WHERE id = $1`, id,
	).Scan(&submodelID); err != nil {
		return "", fmt.Errorf("resolve submodel %d identifier: %w", id, err)
	}
	return submodelID, nil
}

// modellingKindName maps the BaSyx-Go integer model_type... modelling_kind
// to the spec ModellingKind literal via the SDK's own table, rather than a
// hand-written switch that can silently desync from it (see keyTypeName's
// doc comment for the enum this already happened to once, in
// postgres/scanner).
func modellingKindName(kind int) string {
	if s, ok := stringification.ModellingKindToString(aastypes.ModellingKind(kind)); ok {
		return s
	}
	return "Instance"
}

// entityTypeName maps the BaSyx-Go integer entity_type to the spec
// EntityType literal via the SDK's own table.
func entityTypeName(t int) string {
	if s, ok := stringification.EntityTypeToString(aastypes.EntityType(t)); ok {
		return s
	}
	return "SelfManagedEntity"
}

// basicEventDirectionName maps the BaSyx-Go integer direction to the spec
// Direction literal via the SDK's own table.
func basicEventDirectionName(d int) string {
	if s, ok := stringification.DirectionToString(aastypes.Direction(d)); ok {
		return s
	}
	return "output"
}

// basicEventStateName maps the BaSyx-Go integer state to the spec
// StateOfEvent literal via the SDK's own table.
func basicEventStateName(s int) string {
	if v, ok := stringification.StateOfEventToString(aastypes.StateOfEvent(s)); ok {
		return v
	}
	return "on"
}

// referenceTypeName maps the BaSyx-Go integer reference `type` to the spec
// ReferenceTypes literal via the SDK's own table.
func referenceTypeName(t int) string {
	if s, ok := stringification.ReferenceTypesToString(aastypes.ReferenceTypes(t)); ok {
		return s
	}
	return "ModelReference"
}

// keyTypeName maps the BaSyx-Go integer reference key `type` (persisted as
// int(aastypes.KeyTypes)) to the spec KeyTypes literal, via the SDK's own table.
func keyTypeName(t int) string {
	if s, ok := stringification.KeyTypesToString(aastypes.KeyTypes(t)); ok {
		return s
	}
	return "GlobalReference"
}

// xsdTypeName maps the BaSyx-Go integer `value_type` to the spec xsd string.
// BaSyx Go persists it as int(aastypes.DataTypeDefXSD) (0-based iota), so we
// drive the mapping from the SDK's own table rather than a hand-written switch
// (the hand-written version was off-by-one and dropped hexBinary). Unknown
// values fall back to xs:string, matching the SDK default for Property.
func xsdTypeName(valueType int) string {
	if s, ok := stringification.DataTypeDefXSDToString(aastypes.DataTypeDefXSD(valueType)); ok {
		return s
	}
	return "xs:string"
}

// aasSubmodelElementsTypeName maps the BaSyx-Go integer `type_value_list_element`
// to the spec element-type string used by typeValueListElement. BaSyx Go stores
// it as int(aastypes.AASSubmodelElements) (0-based iota); it is NOT an xsd type.
func aasSubmodelElementsTypeName(t int) string {
	if s, ok := stringification.AASSubmodelElementsToString(aastypes.AASSubmodelElements(t)); ok {
		return s
	}
	return "SubmodelElement"
}

func setIfNotEmpty(m map[string]any, key, val string) {
	if val != "" {
		m[key] = val
	}
}

func setIfSet(m map[string]any, key string, val any) {
	if val != nil {
		m[key] = val
	}
}

func setIfNotNil(m map[string]any, key string, val *string) {
	if val != nil {
		m[key] = *val
	}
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
