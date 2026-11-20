package conceptdescription

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

func readFullConceptDescription(ctx context.Context, q pgq.Querier, cdID string) (aastypes.IConceptDescription, error) {
	var data []byte
	err := q.QueryRow(ctx, `SELECT data FROM concept_description WHERE id = $1`, cdID).Scan(&data)
	if err != nil {
		return nil, fmt.Errorf("query concept_description: %w", err)
	}

	var jsonable map[string]any
	if err := json.Unmarshal(data, &jsonable); err != nil {
		return nil, fmt.Errorf("unmarshal concept_description data: %w", err)
	}

	return jsonization.ConceptDescriptionFromJsonable(jsonable)
}
