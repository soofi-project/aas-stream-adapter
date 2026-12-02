// Package cdc provides entity-agnostic helpers for decoding MongoDB
// change-data-capture (change-stream) events into JSON-shaped data that the
// AAS Go SDK jsonization helpers can consume.
//
// The helpers are shared by the per-entity source adapters (aas, submodel):
// from a change-stream perspective every BaSyx MongoDB backend is a collection
// of JSON documents, so the BSON decoding and normalization logic is identical
// and lives here rather than being duplicated per adapter.
package cdc

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ChangeEvent is a partial decode of a MongoDB change-stream event document.
// Only the fields used by the adapters are declared; everything else
// (ns, etc.) is ignored.
type ChangeEvent struct {
	OperationType string   `bson:"operationType"`
	FullDocument  bson.Raw `bson:"fullDocument"`
	// FullDocumentBeforeChange carries the pre-image of the document for
	// update/replace/delete operations. It is only populated when the change
	// stream was opened with fullDocumentBeforeChange and the collection has
	// changeStreamPreAndPostImages enabled (see EnablePreImages); otherwise it
	// is empty and differential diffing is skipped for the event.
	FullDocumentBeforeChange bson.Raw `bson:"fullDocumentBeforeChange"`
	// DocumentKey carries the _id of the affected document.
	//
	// BaSyx Java stores entities (AAS shells, submodels) with the entity id
	// (a string, often an IRI) as the _id. We declare ID as a string for
	// ergonomics. Note that DocumentKey is decoded as part of the single
	// top-level bson.Unmarshal in DecodeChangeEvent: if the _id ever turns
	// out to be a non-string BSON type (e.g. an ObjectID) in some deployment,
	// that Unmarshal call fails for EVERY operation type, not just delete —
	// the adapter would stop emitting events entirely.
	DocumentKey struct {
		ID string `bson:"_id"`
	} `bson:"documentKey"`
	ClusterTime       bson.Timestamp     `bson:"clusterTime"`
	WallTime          time.Time          `bson:"wallTime"`
	UpdateDescription *UpdateDescription `bson:"updateDescription"`
}

// UpdateDescription carries the per-field change details MongoDB includes for
// "update" operation types. For "replace", "insert", and "delete" it is nil.
type UpdateDescription struct {
	// UpdatedFields maps dotted field paths to their new values. Only present
	// for "update" operations.
	UpdatedFields bson.Raw `bson:"updatedFields"`
	// RemovedFields lists field paths that were unset. Only present for
	// "update" operations.
	RemovedFields []string `bson:"removedFields"`
	// TruncatedArrays lists arrays that were truncated (e.g. $pull). Only
	// present for "update" operations.
	TruncatedArrays []bson.Raw `bson:"truncatedArrays"`
}

// DecodeChangeEvent decodes a raw MongoDB change-stream event (the document
// returned by ChangeStream.Decode) into a ChangeEvent via a single top-level
// bson.Unmarshal.
func DecodeChangeEvent(raw bson.Raw) (ChangeEvent, error) {
	var ce ChangeEvent
	if err := bson.Unmarshal(raw, &ce); err != nil {
		return ChangeEvent{}, fmt.Errorf("unmarshal change event: %w", err)
	}
	return ce, nil
}

// Timestamp returns the event time: WallTime when set, otherwise the cluster
// time converted from Unix seconds (UTC).
func (ce ChangeEvent) Timestamp() time.Time {
	if !ce.WallTime.IsZero() {
		return ce.WallTime
	}
	return time.Unix(int64(ce.ClusterTime.T), 0).UTC()
}

// CommitIDFromClusterTime formats a change-stream clusterTime as the commit
// correlation identifier "<seconds>_<increment>". It is the same join key the
// ordering harness matches its ground truth against, and it is derived from
// the log position rather than generated at publication time, so a
// re-processed change yields the same identifier (stable across a replay).
func CommitIDFromClusterTime(ct bson.Timestamp) string {
	return fmt.Sprintf("%d_%d", ct.T, ct.I)
}

// CompareCommitID orders two commit IDs produced by CommitIDFromClusterTime,
// returning a negative number if a is earlier than b, zero if equal, and a
// positive number if a is later than b.
//
// The commit ID format ("<seconds>_<increment>") is not lexically sortable
// (unpadded integers: "1700000000_10" sorts before "1700000000_9" as
// strings), so callers that need to order commits (e.g. a watermark barrier)
// must use this instead of comparing the strings directly. A malformed ID
// (one that doesn't parse) compares as always-earlier than a well-formed one,
// so a watermark wait against it degrades to its timeout instead of
// panicking; two malformed IDs compare equal.
func CompareCommitID(a, b string) int {
	aT, aI, aOK := parseCommitID(a)
	bT, bI, bOK := parseCommitID(b)
	if !aOK && !bOK {
		return 0
	}
	if !aOK {
		return -1
	}
	if !bOK {
		return 1
	}
	if aT != bT {
		if aT < bT {
			return -1
		}
		return 1
	}
	if aI != bI {
		if aI < bI {
			return -1
		}
		return 1
	}
	return 0
}

func parseCommitID(id string) (t, i uint32, ok bool) {
	sep := strings.IndexByte(id, '_')
	if sep < 0 {
		return 0, 0, false
	}
	tPart, iPart := id[:sep], id[sep+1:]
	tVal, err := strconv.ParseUint(tPart, 10, 32)
	if err != nil {
		return 0, 0, false
	}
	iVal, err := strconv.ParseUint(iPart, 10, 32)
	if err != nil {
		return 0, 0, false
	}
	return uint32(tVal), uint32(iVal), true
}

// CommitIDFromRaw extracts the commit identifier from a raw change-stream
// document for the adapters that map the raw bson directly (aas,
// conceptdescription). Every change-stream document carries a clusterTime;
// when it is missing (a malformed record), an empty identifier is returned so
// the event is still published without a correlation group.
func CommitIDFromRaw(raw bson.Raw) string {
	t, i, ok := raw.Lookup("clusterTime").TimestampOK()
	if !ok {
		return ""
	}
	return CommitIDFromClusterTime(bson.Timestamp{T: t, I: i})
}

// reservedKeys are document fields the persistence layer adds that are not part
// of the AAS JSON model and that the AAS Go SDK jsonization helpers reject as
// unexpected properties. "_id" is MongoDB's mandatory primary key (always
// present in a change-stream fullDocument); "_class" is the Spring Data MongoDB
// type hint BaSyx Java writes. AAS itself uses "id", never "_id".
var reservedKeys = map[string]struct{}{
	"_id":    {},
	"_class": {},
}

// DecodeDocument converts the fullDocument of a change event (BSON) into a
// JSON-shaped map[string]any suitable for the AAS Go SDK jsonization helpers.
//
// The document is decoded to map[string]any first, then nested BSON container
// types (bson.D, bson.A) are recursively normalized to plain Go map/slice
// types, since bson.Unmarshal leaves them as bson.* types by default. Then:
//   - the AAS id is restored from the Mongo _id (BaSyx stores it only there),
//   - the modelType discriminator is synthesized from the Spring _class type
//     hint where it is missing (synthesizeModelTypeFromClass) — this MUST run
//     before the _class strip below, since it reads _class,
//   - the persistence-layer keys the AAS model does not know (reservedKeys:
//     MongoDB's "_id", Spring Data's "_class") are stripped recursively,
//   - finally the BaSyx-Java enum names are translated back to the AAS-spec
//     values the SDK requires (normalizeEnums).
//
// The real BaSyx aas-environment contract test confirmed BaSyx persists
// the AAS payload at the document root (no custom-field wrapping), so the
// earlier payload-nesting concern does not arise.
func DecodeDocument(doc bson.Raw) (map[string]any, error) {
	if len(doc) == 0 {
		return nil, errors.New("fullDocument is empty")
	}
	var m map[string]any
	if err := bson.Unmarshal(doc, &m); err != nil {
		return nil, fmt.Errorf("decode to map: %w", err)
	}
	normalized := NormalizeBSONValue(m).(map[string]any)
	synthesizeIDFromMongoID(normalized)
	synthesizeModelTypeFromClass(normalized)
	stripReservedKeys(normalized)
	normalizeEnums(normalized)
	pruneEmptyContainers(normalized)
	return normalized, nil
}

// synthesizeIDFromMongoID copies a string, root-level "_id" into the AAS "id"
// field when "id" is absent.
//
// BaSyx-Java uses the AAS id (an IRI) directly as the MongoDB _id and does not
// persist a separate "id" field (confirmed against the aas-environment
// image). Since stripReservedKeys removes _id, the Identifiable.id the AAS spec
// and the SDK require would otherwise be lost. A non-string _id (e.g. an
// ObjectID from a non-BaSyx writer) and an already-present "id" are left
// untouched, so documents that already carry "id" (the controlled-insert
// fixtures) are unaffected.
func synthesizeIDFromMongoID(m map[string]any) {
	if id, ok := m["id"].(string); ok && id != "" {
		return
	}
	if oid, ok := m["_id"].(string); ok {
		m["id"] = oid
	}
}

// EnsureModelType sets m["modelType"] to modelType when absent.
//
// BaSyx-Java does not persist the modelType discriminator (it is implied by the
// collection and the Spring _class), but the AAS Go SDK jsonization helpers
// require it (the Referable contract, DotAAS Part 1). Each per-entity mapping
// calls this with its own ModelType. An already-present "modelType" (e.g. the
// controlled-insert fixtures) is left untouched.
func EnsureModelType(m map[string]any, modelType string) {
	if _, ok := m["modelType"]; !ok {
		m["modelType"] = modelType
	}
}

// modelTypeClasses is the set of AAS types that carry a modelType discriminator
// in the AAS JSON model. BaSyx-Java persists a 1:1 mirror of the aas4j Java
// classes and records the concrete type only in the Spring "_class" hint, never
// as modelType. synthesizeModelTypeFromClass restores modelType for these types
// from _class; types NOT in this set (Reference, LangString*, AssetInformation,
// Qualifier, …) must NOT get one, or the SDK rejects the document with
// "Unexpected property: modelType".
//
// The set is the complete list of schemas declaring `modelType` in DotAAS Part 1
// Metamodel Schemas V3.1.2 (admin-shell-io/aas-specs-api,
// Part1-MetaModel-Schemas/openapi.yaml — each declares pattern "^<Type>$").
// Bump together with the spec version.
var modelTypeClasses = map[string]struct{}{
	"AnnotatedRelationshipElement": {},
	"AssetAdministrationShell":     {},
	"BasicEventElement":            {},
	"Blob":                         {},
	"Capability":                   {},
	"ConceptDescription":           {},
	"DataSpecificationIec61360":    {},
	"Entity":                       {},
	"File":                         {},
	"MultiLanguageProperty":        {},
	"Operation":                    {},
	"Property":                     {},
	"Range":                        {},
	"ReferenceElement":             {},
	"RelationshipElement":          {},
	"Submodel":                     {},
	"SubmodelElementCollection":    {},
	"SubmodelElementList":          {},
}

// synthesizeModelTypeFromClass recursively restores the AAS modelType
// discriminator from the Spring "_class" type hint for every map that lacks
// modelType and whose _class names a modelType-bearing type (modelTypeClasses).
//
// The aas4j impl class name is the modelType prefixed with "Default" (e.g.
// "…impl.DefaultProperty" → "Property"). The simple name is the segment after
// the last '.'. A map that already has modelType (e.g. the controlled-insert
// fixtures) is left untouched. This MUST run before stripReservedKeys, which
// removes _class.
func synthesizeModelTypeFromClass(v any) {
	switch x := v.(type) {
	case map[string]any:
		if _, hasModelType := x["modelType"]; !hasModelType {
			if class, ok := x["_class"].(string); ok {
				simple := class[strings.LastIndex(class, ".")+1:]
				if mt := strings.TrimPrefix(simple, "Default"); mt != simple {
					if _, isModelType := modelTypeClasses[mt]; isModelType {
						x["modelType"] = mt
					}
				}
			}
		}
		for _, vv := range x {
			synthesizeModelTypeFromClass(vv)
		}
	case []any:
		for _, item := range x {
			synthesizeModelTypeFromClass(item)
		}
	}
}

// specEnumValues maps an AAS document key to the canonical spec values its enum
// admits (DotAAS Part 1 Metamodel Schemas V3.1.2). BaSyx-Java persists the Java
// enum constant name (Enum.name()) for EVERY enum, not just the PascalCase ones:
// Direction "INPUT", StateOfEvent "OFF" and DataTypeDefXsd "INT" reach MongoDB
// just as AssetKind "INSTANCE" does. normalizeEnums matches the persisted value
// against these spec values by canonical form (see canonicalizeEnum), so the
// exact Java spelling (e.g. BASE64BINARY vs BASE64_BINARY) does not matter and
// already-canonical values are left untouched.
var specEnumValues = map[string][]string{
	"assetKind": {"Instance", "NotApplicable", "Role", "Type"},
	// ModellingKind (HasKind.kind) and QualifierKind (Qualifier.kind) share "kind".
	"kind":       {"Instance", "Template", "ConceptQualifier", "TemplateQualifier", "ValueQualifier"},
	"entityType": {"CoManagedEntity", "SelfManagedEntity"},
	"direction":  {"input", "output"},
	"state":      {"on", "off"},
	"valueType":  dataTypeDefXsd,
	// SubmodelElementList.valueTypeListElement is also a DataTypeDefXsd.
	"valueTypeListElement": dataTypeDefXsd,
	// SubmodelElementList.typeValueListElement is an AasSubmodelElements.
	"typeValueListElement": {
		"AnnotatedRelationshipElement", "BasicEventElement", "Blob", "Capability",
		"DataElement", "Entity", "EventElement", "File", "MultiLanguageProperty",
		"Operation", "Property", "Range", "ReferenceElement", "RelationshipElement",
		"SubmodelElement", "SubmodelElementCollection", "SubmodelElementList",
	},
	// DataSpecificationIec61360.dataType — already UPPER_SNAKE in the spec, so
	// the mapping is effectively idempotent, but listing it keeps the handling
	// uniform and robust to spelling.
	"dataType": {
		"BLOB", "BOOLEAN", "DATE", "FILE", "HTML", "INTEGER_COUNT",
		"INTEGER_CURRENCY", "INTEGER_MEASURE", "IRDI", "IRI", "RATIONAL",
		"RATIONAL_MEASURE", "REAL_COUNT", "REAL_CURRENCY", "REAL_MEASURE",
		"STRING", "STRING_TRANSLATABLE", "TIME", "TIMESTAMP",
	},
}

// Reference.type (ReferenceTypes) and Key.type (KeyTypes) are enums under the
// key "type", but so is no other "type": Qualifier.type is free text
// (QualifierType is a NameType). So "type" is not in specEnumValues;
// normalizeEnums rewrites it only by context, on a Reference (a map with a
// "keys" array) and on the keys inside it, and leaves every other "type" as
// written.
var (
	referenceTypes = []string{"ExternalReference", "ModelReference"}
	keyTypes       = []string{
		"AnnotatedRelationshipElement", "AssetAdministrationShell",
		"BasicEventElement", "Blob", "Capability", "ConceptDescription",
		"DataElement", "Entity", "EventElement", "File", "FragmentReference",
		"GlobalReference", "Identifiable", "MultiLanguageProperty", "Operation",
		"Property", "Range", "Referable", "ReferenceElement", "RelationshipElement",
		"Submodel", "SubmodelElement", "SubmodelElementCollection",
		"SubmodelElementList",
	}
	referenceTypeLookup = canonicalLookup(referenceTypes)
	keyTypeLookup       = canonicalLookup(keyTypes)
)

// dataTypeDefXsd is the DataTypeDefXsd enum (Property/Range valueType). Spec
// values are xs:-prefixed; BaSyx persists the Java name (INT, DATE_TIME, …).
var dataTypeDefXsd = []string{
	"xs:anyURI", "xs:base64Binary", "xs:boolean", "xs:byte", "xs:date",
	"xs:dateTime", "xs:decimal", "xs:double", "xs:duration", "xs:float",
	"xs:gDay", "xs:gMonth", "xs:gMonthDay", "xs:gYear", "xs:gYearMonth",
	"xs:hexBinary", "xs:int", "xs:integer", "xs:long", "xs:negativeInteger",
	"xs:nonNegativeInteger", "xs:nonPositiveInteger", "xs:positiveInteger",
	"xs:short", "xs:string", "xs:time", "xs:unsignedByte", "xs:unsignedInt",
	"xs:unsignedLong", "xs:unsignedShort",
}

// enumLookup is specEnumValues indexed by field then by canonical form, built
// once at init: canonicalizeEnum(specValue) → specValue.
var enumLookup = buildEnumLookup()

func buildEnumLookup() map[string]map[string]string {
	out := make(map[string]map[string]string, len(specEnumValues))
	for field, values := range specEnumValues {
		out[field] = canonicalLookup(values)
	}
	return out
}

// canonicalLookup indexes spec values by canonical form:
// canonicalizeEnum(specValue) → specValue.
func canonicalLookup(values []string) map[string]string {
	byCanon := make(map[string]string, len(values))
	for _, v := range values {
		byCanon[canonicalizeEnum(v)] = v
	}
	return byCanon
}

// normalizeField replaces m[k] with its spec value when it is a string that
// matches one in byCanon by canonical form, and leaves it untouched otherwise.
func normalizeField(m map[string]any, k string, byCanon map[string]string) {
	if s, isStr := m[k].(string); isStr {
		if want, found := byCanon[canonicalizeEnum(s)]; found {
			m[k] = want
		}
	}
}

// canonicalizeEnum reduces an enum value to a spelling-insensitive key: lower
// case, the "xs:" prefix dropped, and all non-alphanumeric characters removed.
// So the Java name "DATE_TIME" and the spec value "xs:dateTime" both reduce to
// "datetime", and "NOT_APPLICABLE" and "NotApplicable" both to "notapplicable".
func canonicalizeEnum(s string) string {
	s = strings.ToLower(s)
	s = strings.TrimPrefix(s, "xs:")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// normalizeEnums recursively rewrites BaSyx-Java enum names in v to their
// AAS-spec values (see specEnumValues). A registered field whose value matches a
// spec value by canonical form is replaced with that spec value; values that
// match nothing are left untouched (no silent data loss — the SDK surfaces the
// real error downstream). Already-canonical values map to themselves, so
// documents from other writers (e.g. the controlled-insert fixtures) are
// unaffected. "type" is rewritten only on a Reference and its keys (see
// referenceTypes).
func normalizeEnums(v any) {
	switch x := v.(type) {
	case map[string]any:
		if keys, isRef := x["keys"].([]any); isRef {
			normalizeField(x, "type", referenceTypeLookup)
			for _, key := range keys {
				if km, ok := key.(map[string]any); ok {
					normalizeField(km, "type", keyTypeLookup)
				}
			}
		}
		for k, vv := range x {
			if byCanon, ok := enumLookup[k]; ok {
				normalizeField(x, k, byCanon)
			}
			normalizeEnums(vv)
		}
	case []any:
		for _, item := range x {
			normalizeEnums(item)
		}
	}
}

// stripReservedKeys recursively removes reservedKeys from m and any nested
// maps (including those inside slices), so the persistence layer's metadata
// never reaches the AAS SDK jsonization helpers.
func stripReservedKeys(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k := range reservedKeys {
			delete(x, k)
		}
		for _, vv := range x {
			stripReservedKeys(vv)
		}
	case []any:
		for _, item := range x {
			stripReservedKeys(item)
		}
	}
}

// pruneEmptyContainers recursively removes map entries whose values are empty
// slices or empty maps (slice items are recursed into but never removed, so
// element order and indices stay stable). Empty containers carry no
// information in the AAS JSON model (e.g. description: [], qualifiers: []) —
// aas-core forbids serializing empty optional arrays — but they bloat the
// wire format, so we strip them after all other processing.
func pruneEmptyContainers(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, vv := range x {
			pruneEmptyContainers(vv)
			switch val := x[k].(type) {
			case []any:
				if len(val) == 0 {
					delete(x, k)
				}
			case map[string]any:
				if len(val) == 0 {
					delete(x, k)
				}
			}
		}
	case []any:
		for _, item := range x {
			pruneEmptyContainers(item)
		}
	}
}

// NormalizeBSONValue recursively converts BSON-specific container types
// (bson.D, bson.A) into plain Go map/slice types so the AAS Go SDK's
// jsonization helpers (which expect JSON-shaped maps) accept them. These are
// the only container types the driver produces when decoding a document into
// map[string]any (the path used by DecodeDocument).
//
// Binary data of the generic subtypes becomes a standard, padded base64
// string, the JSON form of an AAS byte array: BaSyx Java stores Blob.value
// (Java byte[]) as BSON Binary, and the SDK accepts only base64 text there.
// Other subtypes (UUID, MD5, user-defined, ...) hold no AAS byte array and
// are left as they are, so the SDK reports them rather than this function
// reinterpreting them.
//
// Primitive BSON types (string, int64, float64, bool, time.Time, ...) are
// returned as-is — they round-trip through the SDK without issue.
func NormalizeBSONValue(v any) any {
	switch x := v.(type) {
	case bson.Binary:
		if x.Subtype == bson.TypeBinaryGeneric || x.Subtype == bson.TypeBinaryBinaryOld {
			return base64.StdEncoding.EncodeToString(x.Data)
		}
		return v
	case bson.D:
		out := make(map[string]any, len(x))
		for _, e := range x {
			out[e.Key] = NormalizeBSONValue(e.Value)
		}
		return out
	case bson.A:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = NormalizeBSONValue(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, vv := range x {
			out[k] = NormalizeBSONValue(vv)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = NormalizeBSONValue(item)
		}
		return out
	default:
		return v
	}
}
