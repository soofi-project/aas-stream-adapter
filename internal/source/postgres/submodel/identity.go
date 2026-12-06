package submodel

import (
	"context"
	"fmt"
	"strconv"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// Identity lookups of the derivation: which submodel and root an element
// belongs to, which identifier a submodel surrogate has. Content is read by
// BaSyx Go's own read path (dbReader), these are the adapter's own.

// both are optional in AAS, and the columns are never written with a
// meaningful empty string.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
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
