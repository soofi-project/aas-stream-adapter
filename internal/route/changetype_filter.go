package route

import (
	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// Change-type IRIs the IDTA Discussion Paper "Understanding AAS Events" uses
// as a BasicEventElement's semanticId to name the kind of change it is meant
// to report. They are recognised in addition to the adapter's own,
// configurable vocabulary (event.ChangeTypeSemantics).
const (
	DiscussionPaperEventCreate = "https://www.AAS.io/Event/create"
	DiscussionPaperEventUpdate = "https://www.AAS.io/Event/update"
	DiscussionPaperEventDelete = "https://www.AAS.io/Event/delete"
)

// changeTypeVocabulary maps every recognised change-type IRI to its kind.
type changeTypeVocabulary map[string]changeKind

func newChangeTypeVocabulary(sem event.ChangeTypeSemantics) changeTypeVocabulary {
	v := changeTypeVocabulary{
		DiscussionPaperEventCreate: kindCreated,
		DiscussionPaperEventUpdate: kindUpdated,
		DiscussionPaperEventDelete: kindDeleted,
	}
	for iri, k := range map[string]changeKind{sem.Created: kindCreated, sem.Updated: kindUpdated, sem.Deleted: kindDeleted} {
		if iri != "" {
			v[iri] = k
		}
	}
	return v
}

// restriction reports the kind of change a registration is restricted to.
// AAS Part 1 gives the BasicEventElement no attribute that selects a kind of
// change, so a BEE reports every change of its observed element -- unless its
// semanticId is one of the recognised change-type IRIs, the Discussion
// Paper's way of modelling a BEE per change type. Then the BEE reports only
// that kind, so an event never carries a sourceSemanticId that names a
// different kind than its changeType. Any other semanticId (a domain meaning,
// a typo) restricts nothing.
func (v changeTypeVocabulary) restriction(reg scanner.DiscoveredEventElement) (changeKind, bool) {
	for _, k := range aasref.ReferenceKeys(reg.SemanticID) {
		if kind, ok := v[k.Value]; ok {
			return kind, true
		}
	}
	return 0, false
}

// admits reports whether the registration takes an event whose wire change
// type is kind.
func (v changeTypeVocabulary) admits(reg scanner.DiscoveredEventElement, kind changeKind) bool {
	only, restricted := v.restriction(reg)
	return !restricted || only == kind
}

// vocabulary returns the router's change-type vocabulary, built once from
// ChangeTypes (or the environment, when ChangeTypes is zero).
func (r *BasicEventElementRouter) vocabulary() changeTypeVocabulary {
	r.vocabOnce.Do(func() {
		sem := r.ChangeTypes
		if sem == (event.ChangeTypeSemantics{}) {
			sem = event.LoadChangeTypeSemantics()
		}
		r.vocab = newChangeTypeVocabulary(sem)
	})
	return r.vocab
}

// aasWireKindOf is the change kind an AAS event carries on the wire
// (aasChangeSemantic), which can differ from the kind it sorts by
// (aasChangeKindOf): a removed submodel reference sorts as a delete but goes
// out as an update of the shell.
func aasWireKindOf(t event.AasEventType) changeKind {
	switch t {
	case event.AasCreated, event.SmRefAdded:
		return kindCreated
	case event.AasDeleted:
		return kindDeleted
	default:
		return kindUpdated // AasUpdated, AssetInformationSet, SmRefDeleted
	}
}
