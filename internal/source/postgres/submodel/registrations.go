package submodel

import (
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// basicEventElementKeyType is the reference key type keyTypeOfSMETuple
// returns for a BasicEventElement row.
var basicEventElementKeyType = aasref.ModelTypeKeyType(aastypes.ModelTypeBasicEventElement)
