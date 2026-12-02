package route

import (
	"log/slog"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// entityRouterBase is what the AAS and ConceptDescription routers share: a
// logger and the dispatcher, built once from the router's configuration.
// Unlike the submodel router they have no commit gate and no SME snapshots:
// nothing the route index Maintainer does has to wait for or be waited on by
// these pipelines, and their events carry no submodel to expand.
type entityRouterBase struct {
	setupOnce sync.Once
	log       *slog.Logger
	disp      dispatcher
}

// setup builds the base from the router's Log, ChangeTypes, KnownBroker and
// ValidTopic on first use. They must be set before the router is used.
func (b *entityRouterBase) setup(log *slog.Logger, changeTypes event.ChangeTypeSemantics, knownBroker func(string) bool, validTopic func(brokerKey, topic string) error) {
	b.setupOnce.Do(func() {
		b.log = routerLogger(log)
		b.disp.vocab = vocabularyFor(changeTypes)
		b.disp.knownBroker = knownBroker
		b.disp.validTopic = validTopic
	})
}

// routerLogger is log, or slog.Default when log is nil.
func routerLogger(log *slog.Logger) *slog.Logger {
	if log == nil {
		return slog.Default()
	}
	return log
}

// vocabularyFor builds the change-type vocabulary from sem, loading it from
// the environment (event.LoadChangeTypeSemantics) when sem is zero, as the
// publishers do.
func vocabularyFor(sem event.ChangeTypeSemantics) changeTypeVocabulary {
	if sem == (event.ChangeTypeSemantics{}) {
		sem = event.LoadChangeTypeSemantics()
	}
	return newChangeTypeVocabulary(sem)
}
