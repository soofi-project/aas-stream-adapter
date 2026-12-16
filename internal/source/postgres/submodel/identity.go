package submodel

import (
	"context"
	"fmt"
	"strconv"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// Identity lookups of the derivation: which identifier a submodel surrogate
// has. Content is read by
// BaSyx Go's own read path (dbReader), these are the adapter's own.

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
