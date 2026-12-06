package aas

import (
	"context"
	"fmt"
	"strconv"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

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
