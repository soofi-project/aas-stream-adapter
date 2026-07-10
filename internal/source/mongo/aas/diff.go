package aas

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// diffEvents compares the pre-image and post-image of an AAS shell and
// expands the change into differential events (#86):
//
//   - submodel reference only in post → SmRefAdded
//   - submodel reference only in pre  → SmRefDeleted
//   - assetInformation JSON differs   → AssetInformationSet
//   - other parts differ              → one trailing AasUpdated
//
// Submodel references have no identity of their own, so they are keyed by
// their serialised JSON form; reference sets are compared as multisets and
// the resulting events are ordered deterministically (deletions before
// additions, each sorted by serialised form).
//
// The error return signals that expansion is not possible (the SDK cannot
// serialise a part of the shell); the caller falls back to a whole-entity
// AasUpdated. An empty, nil-error result means the write was a no-op — the
// caller also falls back there, so an event is never swallowed.
func diffEvents(pre, post aastypes.IAssetAdministrationShell, ts time.Time) ([]event.Event, error) {
	preRefs, err := refSnapshot(pre)
	if err != nil {
		return nil, fmt.Errorf("pre-image: %w", err)
	}
	postRefs, err := refSnapshot(post)
	if err != nil {
		return nil, fmt.Errorf("post-image: %w", err)
	}

	var deleted, added []string
	for key, n := range preRefs.count {
		for i := postRefs.count[key]; i < n; i++ {
			deleted = append(deleted, key)
		}
	}
	for key, n := range postRefs.count {
		for i := preRefs.count[key]; i < n; i++ {
			added = append(added, key)
		}
	}
	sort.Strings(deleted)
	sort.Strings(added)

	var events []event.Event
	for _, key := range deleted {
		events = append(events, &event.AasEvent{
			Type:        event.SmRefDeleted,
			AAS:         post,
			SubmodelRef: preRefs.ref[key],
			Timestamp:   ts,
		})
	}
	for _, key := range added {
		events = append(events, &event.AasEvent{
			Type:        event.SmRefAdded,
			AAS:         post,
			SubmodelRef: postRefs.ref[key],
			Timestamp:   ts,
		})
	}

	assetInfoChanged, err := assetInformationDiffers(pre, post)
	if err != nil {
		return nil, err
	}
	if assetInfoChanged {
		events = append(events, &event.AasEvent{
			Type:             event.AssetInformationSet,
			AAS:              post,
			AssetInformation: post.AssetInformation(),
			Timestamp:        ts,
		})
	}

	restChanged, err := nonDifferentialPartsDiffer(pre, post)
	if err != nil {
		return nil, err
	}
	if restChanged {
		events = append(events, &event.AasEvent{
			Type:      event.AasUpdated,
			AAS:       post,
			Timestamp: ts,
		})
	}
	return events, nil
}

// refSet indexes the submodel references of a shell by their serialised JSON
// form: count is the multiset (duplicate references are legal on the wire),
// ref keeps one representative IReference per key for the event payload.
type refSet struct {
	count map[string]int
	ref   map[string]aastypes.IReference
}

func refSnapshot(shell aastypes.IAssetAdministrationShell) (refSet, error) {
	refs := shell.Submodels()
	out := refSet{
		count: make(map[string]int, len(refs)),
		ref:   make(map[string]aastypes.IReference, len(refs)),
	}
	for _, r := range refs {
		if r == nil {
			continue
		}
		m, err := jsonization.ToJsonable(r)
		if err != nil {
			return refSet{}, fmt.Errorf("jsonize submodel reference: %w", err)
		}
		data, err := json.Marshal(m)
		if err != nil {
			return refSet{}, fmt.Errorf("marshal submodel reference: %w", err)
		}
		key := string(data)
		out.count[key]++
		out.ref[key] = r
	}
	return out, nil
}

// assetInformationDiffers reports whether the assetInformation blocks of pre
// and post differ in their SDK JSON form.
func assetInformationDiffers(pre, post aastypes.IAssetAdministrationShell) (bool, error) {
	preJSON, err := assetInformationJSON(pre)
	if err != nil {
		return false, fmt.Errorf("pre-image: %w", err)
	}
	postJSON, err := assetInformationJSON(post)
	if err != nil {
		return false, fmt.Errorf("post-image: %w", err)
	}
	return !bytes.Equal(preJSON, postJSON), nil
}

func assetInformationJSON(shell aastypes.IAssetAdministrationShell) ([]byte, error) {
	ai := shell.AssetInformation()
	if ai == nil {
		return nil, nil
	}
	m, err := jsonization.ToJsonable(ai)
	if err != nil {
		return nil, fmt.Errorf("jsonize assetInformation: %w", err)
	}
	return json.Marshal(m)
}

// nonDifferentialPartsDiffer reports whether pre and post differ outside the
// parts covered by differential events (submodels, assetInformation).
func nonDifferentialPartsDiffer(pre, post aastypes.IAssetAdministrationShell) (bool, error) {
	preJSON, err := nonDifferentialJSON(pre)
	if err != nil {
		return false, fmt.Errorf("pre-image: %w", err)
	}
	postJSON, err := nonDifferentialJSON(post)
	if err != nil {
		return false, fmt.Errorf("post-image: %w", err)
	}
	return !bytes.Equal(preJSON, postJSON), nil
}

func nonDifferentialJSON(shell aastypes.IAssetAdministrationShell) ([]byte, error) {
	m, err := jsonization.ToJsonable(shell)
	if err != nil {
		return nil, fmt.Errorf("jsonize shell %s: %w", shell.ID(), err)
	}
	delete(m, "submodels")
	delete(m, "assetInformation")
	return json.Marshal(m)
}
