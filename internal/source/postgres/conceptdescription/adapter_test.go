package conceptdescription

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

func TestAdapterImplementsSourceAdapter(t *testing.T) {
	a := &Adapter{}
	var _ mirror.SourceAdapter = a
}
