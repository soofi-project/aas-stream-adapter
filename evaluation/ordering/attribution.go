package ordering

import (
	"fmt"
)

// AttributionMode names how an arm's events are turned into deliveries of
// committed values. The empty mode is the classic one-message-one-value path
// every arm used before the PCN workload (ExtractProbe per message, scored by
// ExtractSequence and MeasureLatency), and arms in it never meet an Attributor.
type AttributionMode string

const (
	// AttributeIdentity: every message carries at most one value, and every
	// message carrying one is a delivery of it. Duplicates are kept, because a
	// second delivery of one value is a finding. This is BaSyx Go's outbox:
	// one pcn.v1 per record.
	AttributeIdentity AttributionMode = "identity"
	// AttributeSnapshot: a message carries the state of a container, so every
	// earlier value appears again in every later message. A value is delivered
	// by the FIRST message of the arm that carries it, over the whole run;
	// later messages carrying it again are snapshots, not duplicates. The CDC
	// arms are scored this way on the PCN workload. With element-granular
	// events (#333) the adapter's event for a record POST is the created record
	// alone, so each message carries one new value and the mode scores it like
	// identity. It stays because an event that carries a container's state
	// (a record collection with every record so far) is scored correctly too.
	AttributeSnapshot AttributionMode = "snapshot"
)

// AttributionModeFor names the mode arm's events are attributed in under
// workload, or "" for the classic path. The outbox arm is identity on every
// workload (it only exists on the pcn workload, see Config.IncludeOutbox); the
// CDC arms switch to snapshot on the pcn workload only, so every other
// workload keeps the scoring it was measured with.
func AttributionModeFor(arm Arm, workload WorkloadKind) AttributionMode {
	switch {
	case arm == ArmBasyxOutbox:
		return AttributeIdentity
	case workload == WorkloadPCN && isPipelineArm(arm):
		return AttributeSnapshot
	default:
		return ""
	}
}

// Attribution is what an attributed arm reports beside its Defects. It is a
// separate struct, nil for classic arms, so result files of every other
// workload keep their exact shape.
type Attribution struct {
	Mode AttributionMode `json:"mode"`
	// Carriers counts messages that carried at least one value of the run's
	// submodels. In identity mode it equals the deliveries before the
	// carry-over filter; in snapshot mode it is the event count, which is not
	// the delivery count (ObservedEvents) — that is the point of the mode.
	Carriers int `json:"carriers"`
	// Redundant counts carriers that delivered no new value: every value they
	// held was already delivered by an earlier message. Snapshot mode only.
	Redundant int `json:"redundant"`
	// Coalesced counts carriers that delivered more than one new value — two
	// commits folded into one event. Each value still gets its own delivery,
	// timed at the coalescing message. Snapshot mode only.
	Coalesced int `json:"coalesced"`
	// CarriedOver counts deliveries of values an earlier cell of the run
	// issued: late, but neither foreign nor this cell's. They are left out of
	// this cell's scoring instead of reading as Unexpected.
	CarriedOver int `json:"carried_over"`
	// ForeignSubmodel counts messages about submodels outside the run's PCN
	// set — the stack's demo seed goes through the same topics — which are
	// ignored rather than scored.
	ForeignSubmodel int `json:"foreign_submodel"`
	// Submodels, SubmodelComparablePairs and SubmodelInvertedPairs score the
	// order within each submodel: the deliveries grouped by the submodel
	// their event named, each group compared against the commit order of its
	// own values, summed over the groups. It is the order BaSyx Go's outbox
	// promises (one ordering key per submodel), where the global inversion
	// count mixes submodels it never promised to order against each other.
	Submodels               int `json:"submodels"`
	SubmodelComparablePairs int `json:"submodel_comparable_pairs"`
	SubmodelInvertedPairs   int `json:"submodel_inverted_pairs"`
}

// AttributedDelta is one take() delta of an arm, attributed.
type AttributedDelta struct {
	// Deliveries are the values the delta delivered, in delivery order.
	Deliveries []Delivery
	// Skipped counts messages of the run's submodels that carried no value
	// (submodel.updated.v1 on the outbox, an empty Records on the adapter).
	Skipped int
	// Stats carries Carriers, Redundant, Coalesced and ForeignSubmodel; the
	// scoring fills the rest.
	Stats Attribution
}

// Attributor turns one arm's messages into deliveries, keeping the state the
// snapshot mode needs across every delta of the run — including the pre-gate
// drain, which must be fed to it too, or a value a drained message already
// carried would be credited to the first cell.
type Attributor struct {
	schema      Schema
	elementPath string
	mode        AttributionMode
	// scope is the run's submodel set; nil scores every submodel.
	scope map[string]bool
	// issued is every value the run has issued so far, across cells.
	issued map[int64]bool
	// seen is every value the arm has delivered so far (snapshot mode).
	seen map[int64]bool
}

// NewAttributor returns an attributor for one arm. submodels is the run's
// submodel set (cfg.SubmodelIDs); empty scores every submodel.
func NewAttributor(schema Schema, elementPath string, mode AttributionMode, submodels []string) (*Attributor, error) {
	if mode != AttributeIdentity && mode != AttributeSnapshot {
		return nil, fmt.Errorf("ordering: unknown attribution mode %q", mode)
	}
	a := &Attributor{
		schema:      schema,
		elementPath: elementPath,
		mode:        mode,
		issued:      map[int64]bool{},
		seen:        map[int64]bool{},
	}
	if len(submodels) > 0 {
		a.scope = make(map[string]bool, len(submodels))
		for _, id := range submodels {
			a.scope[id] = true
		}
	}
	return a, nil
}

// Mode reports the attributor's mode.
func (a *Attributor) Mode() AttributionMode { return a.mode }

// Issue records values the run issued. Call it with each cell's phase.Issued
// before scoring that cell, so a value of an earlier cell can be told apart
// from one the run never issued.
func (a *Attributor) Issue(values []int64) {
	for _, v := range values {
		a.issued[v] = true
	}
}

// inScope reports whether submodel belongs to the run. An event that does not
// state its submodel stays in scope: dropping it would hide a value, keeping it
// lets a wrong one surface as Unexpected.
func (a *Attributor) inScope(submodel string) bool {
	return a.scope == nil || submodel == "" || a.scope[submodel]
}

// Attribute attributes one delta of the arm's messages. An error means a
// message about the run could not be understood, with the same contract as
// ExtractProbe.
func (a *Attributor) Attribute(messages []RecordedMessage) (AttributedDelta, error) {
	delta := AttributedDelta{Stats: Attribution{Mode: a.mode}}
	for i, msg := range messages {
		probes, foreign, err := a.extract(msg.Data)
		if err != nil {
			return AttributedDelta{}, fmt.Errorf("ordering: attribute message %d of %d: %w", i, len(messages), err)
		}
		if foreign {
			delta.Stats.ForeignSubmodel++
			continue
		}
		if len(probes) == 0 {
			delta.Skipped++
			continue
		}
		delta.Stats.Carriers++
		if a.mode == AttributeIdentity {
			for _, p := range probes {
				delta.Deliveries = append(delta.Deliveries, Delivery{Probe: p, At: msg.At})
			}
			continue
		}
		fresh := 0
		for _, p := range probes {
			if a.seen[p.Value] {
				continue
			}
			a.seen[p.Value] = true
			fresh++
			delta.Deliveries = append(delta.Deliveries, Delivery{Probe: p, At: msg.At})
		}
		switch {
		case fresh == 0:
			delta.Stats.Redundant++
		case fresh > 1:
			delta.Stats.Coalesced++
		}
	}
	return delta, nil
}

// extract reads one message's probes. foreign reports a message about a
// submodel outside the run.
func (a *Attributor) extract(data []byte) (probes []Probe, foreign bool, err error) {
	if a.schema == SchemaGoCloudEvents {
		msg, err := decodeEvent(data)
		if err != nil {
			return nil, false, err
		}
		p, verdict, err := extractGoCloudEvents(msg, a.inScope)
		switch {
		case err != nil:
			return nil, false, err
		case verdict == cloudEventForeign:
			return nil, true, nil
		case verdict == cloudEventProbe:
			return []Probe{p}, false, nil
		default:
			return nil, false, nil
		}
	}
	if a.mode == AttributeIdentity {
		p, ok, err := ExtractProbe(a.schema, a.elementPath, data)
		if err != nil || !ok {
			return nil, false, err
		}
		if !a.inScope(p.Submodel) {
			return nil, true, nil
		}
		return []Probe{p}, false, nil
	}
	if a.schema == SchemaIDTA {
		// Scope first, values second: a seed event of another submodel must
		// be ignored even when it holds a same-named property that is not an
		// integer, and it must count as foreign even when it holds nothing.
		msg, err := decodeEvent(data)
		if err != nil {
			return nil, false, err
		}
		if !a.inScope(idtaSubmodel(msg)) {
			return nil, true, nil
		}
		probes, err = idtaProbesWithSubmodel(msg, a.elementPath)
		return probes, false, err
	}
	probes, err = ExtractProbes(a.schema, a.elementPath, data)
	if err != nil {
		return nil, false, err
	}
	if len(probes) > 0 && !a.inScope(probes[0].Submodel) {
		return nil, true, nil
	}
	return probes, false, nil
}

// Score scores one attributed delta against the cell's own commits: the
// defects and latency over the deliveries, with values of earlier cells taken
// out as CarriedOver first, and the per-submodel order on top. Values the run
// never issued stay in and score as Unexpected, which voids the cell.
func (a *Attributor) Score(own []TruthEntry, domain map[int64]bool, delta AttributedDelta) (Defects, Latency, Attribution) {
	stats := delta.Stats
	kept := make([]Delivery, 0, len(delta.Deliveries))
	for _, d := range delta.Deliveries {
		if !domain[d.Value] && a.issued[d.Value] {
			stats.CarriedOver++
			continue
		}
		kept = append(kept, d)
	}

	observed := make([]int64, len(kept))
	for i, d := range kept {
		observed[i] = d.Value
	}
	ownValues := truthValues(own)
	lat, addr := measureDeliveries(own, kept)
	defects := Analyze(ownValues, observed).withAddressing(addr)

	stats.Submodels, stats.SubmodelComparablePairs, stats.SubmodelInvertedPairs = perSubmodelOrder(ownValues, kept)
	return defects, lat, stats
}

// perSubmodelOrder scores the order within each submodel. The grouping comes
// from the events, because the ground truth does not record which submodel a
// commit went to: a value's submodel is the one the event delivering it named.
// Lost values are in no group, but they are in no comparable pair either.
func perSubmodelOrder(truth []int64, deliveries []Delivery) (submodels, comparable, inverted int) {
	bySubmodel := map[string][]int64{}
	var order []string
	submodelOf := map[int64]string{}
	for _, d := range deliveries {
		if _, ok := bySubmodel[d.Submodel]; !ok {
			order = append(order, d.Submodel)
		}
		bySubmodel[d.Submodel] = append(bySubmodel[d.Submodel], d.Value)
		if _, ok := submodelOf[d.Value]; !ok {
			submodelOf[d.Value] = d.Submodel
		}
	}
	for _, s := range order {
		var truthS []int64
		for _, v := range truth {
			if sm, ok := submodelOf[v]; ok && sm == s {
				truthS = append(truthS, v)
			}
		}
		d := Analyze(truthS, bySubmodel[s])
		comparable += d.ComparablePairs
		inverted += d.InvertedPairs
	}
	return len(order), comparable, inverted
}
