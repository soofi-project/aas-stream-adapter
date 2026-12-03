package submodel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/FriedJannik/aas-go-sdk/stringification"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// The BasicEventElement semanticId, read the same way by the bridge's start
// scan (postgres/scanner) and, before BaSyx Go's read path took over
// content, by the stream. The scan still reads it through these helpers.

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

// referenceTypeName maps the BaSyx-Go integer reference `type`.
func referenceTypeName(t int) (string, error) {
	return enumLiteral("ReferenceTypes", t, stringification.ReferenceTypesToString)
}

// keyTypeName maps the BaSyx-Go integer reference key `type`, persisted as
// int(aastypes.KeyTypes).
func keyTypeName(t int) (string, error) {
	return enumLiteral("KeyTypes", t, stringification.KeyTypesToString)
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
