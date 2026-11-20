package wiring

import (
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// Every source the composition root can build must be able to signal
// readiness; a source that cannot would leave READY_FILE unwritten forever.
var (
	_ mirror.ReadyNotifier = (*aas.Adapter)(nil)
	_ mirror.ReadyNotifier = (*submodel.Adapter)(nil)
	_ mirror.ReadyNotifier = (*conceptdescription.Adapter)(nil)
)

// The PostgreSQL sources are pgsource drains; pgsource asserts their
// ReadyNotifier there, since the type is unexported.
