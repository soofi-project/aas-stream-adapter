package mirror

import (
	"context"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// PassthroughRouter is the routing policy of the mirror (cmd/adapter): every
// observed event is published unchanged to the sink's default topic. It is the
// zero-value, no-op Router.
type PassthroughRouter struct{}

// Route returns ev unchanged, addressed at the default destination (no topic
// override, no broker reference).
func (PassthroughRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	return []RoutedEvent{{Event: ev}}, nil
}

// Compile-time assertion that PassthroughRouter satisfies Router.
var _ Router = PassthroughRouter{}
