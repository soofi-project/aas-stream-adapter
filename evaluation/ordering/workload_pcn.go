package ordering

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// Names of the PCN workload's structure. They are the IDTA Product Change
// Notification shape BaSyx Go recognises — a submodel with the PCN semanticId
// and a top-level collection named exactly Records whose direct children are
// the records — so changing them would silently take the writes off BaSyx Go's
// PCN branch and leave its outbox with nothing to deliver.
const (
	// PCNSemanticID is the PCN submodel's semanticId (IRDI). BaSyx Go matches
	// its middle segment 01-AHE582.
	PCNSemanticID = "0173-1#01-AHE582#003"
	// PCNRecordsIDShort is the record container.
	PCNRecordsIDShort = "Records"
	// PCNProbeIDShort is the Property inside each record that carries the
	// record's unique value — the probe.
	PCNProbeIDShort = "ManufacturerChangeID"
	// PCNElementPath is a placeholder for cfg.ElementPath: every record has a
	// path of its own (Records.R<v>.ManufacturerChangeID), so no single element
	// is the probe. It keeps the leaf right for everything keyed on it.
	PCNElementPath = PCNRecordsIDShort + ".R." + PCNProbeIDShort
)

// pcnAPI is the slice of matrix.BasyxAPI the PCN workload needs.
type pcnAPI interface {
	CreateSubmodel(submodel any) error
	CreateElement(submodelID string, element any, parentPath ...string) error
}

// PCNWorkload POSTs a new record into a PCN submodel's Records collection per
// op, the write that makes BaSyx Go emit a Product Change Notification through
// its own outbox. It exists so the harness can time BaSyx Go's own delivery
// against the adapter's on the same commits.
//
// It writes to K submodels per cell, not one, and binds each to a single
// session: BaSyx Go loads a submodel's previous snapshot before it locks the
// submodel, so two concurrent writes to one submodel can diff against the same
// snapshot and duplicate a PCN. With no submodel ever shared, a duplicate PCN
// is a finding rather than a workload artefact. K submodels also keep Records
// at about ops/K entries per cell, because the adapter's payload and BaSyx Go's
// snapshot diff both grow with the collection.
type PCNWorkload struct {
	api pcnAPI
	// perCell is K, the number of submodels each cell writes to.
	perCell int
	// blocks holds one block of perCell submodel ids per cell, created in
	// Prepare. Fresh per cell so that Records starts empty in every cell and
	// the per-cell record count stays comparable across concurrency levels.
	blocks [][]string
	// cell is the index of the block the next Run writes to.
	cell int
	// idPrefix makes the submodel ids unique per run, so a run never writes
	// into a previous run's records. It is the wall clock plus a process-wide
	// sequence: the clock alone repeats for two workloads created within one
	// tick of it (100 ns on Windows), and the sequence alone repeats across
	// processes.
	idPrefix string

	nextSession int

	// rateFor returns the fixed total write rate for a cell of the given
	// session count, zero for closed loop. Nil means closed loop throughout.
	rateFor func(sessions int) float64
	// now and sleepUntil are the clock the pacing runs on, injectable so the
	// tests do not depend on how precisely the host sleeps.
	now        func() time.Time
	sleepUntil func(time.Time)
}

// Pacing constants of a fixed-rate cell.
const (
	// pacingLead puts the first slot this far after the cell starts, so every
	// session's goroutine is running before a slot falls due. Without it the
	// first slot is due at the instant the goroutines are launched and counts
	// as late in every cell.
	pacingLead = 50 * time.Millisecond
	// lateTolerance is how far past its slot a write may start and still count
	// as on time: the scheduler's wake-up jitter, not a writer falling behind.
	lateTolerance = time.Millisecond
)

// SetRate makes the workload pace its writes: rateFor(sessions) is the total
// write rate of a cell with that many sessions, zero for closed loop.
func (w *PCNWorkload) SetRate(rateFor func(sessions int) float64) { w.rateFor = rateFor }

// pcnWorkloadSeq numbers the PCN workloads of this process (see idPrefix).
var pcnWorkloadSeq atomic.Uint64

// NewPCNWorkload returns a PCN workload writing to perCell submodels per cell.
func NewPCNWorkload(api pcnAPI, perCell int) *PCNWorkload {
	return &PCNWorkload{
		api:        api,
		perCell:    perCell,
		idPrefix:   pcnIDPrefix(time.Now(), pcnWorkloadSeq.Add(1)),
		now:        time.Now,
		sleepUntil: func(t time.Time) { time.Sleep(time.Until(t)) },
	}
}

// pcnIDPrefix is the submodel id prefix of one workload: clock and sequence.
func pcnIDPrefix(now time.Time, seq uint64) string {
	return fmt.Sprintf("urn:aas-stream-adapter:ordering:pcn:%d-%d", now.UnixNano(), seq)
}

func (w *PCNWorkload) Name() string { return string(WorkloadPCN) }

// Prepare creates every cell's block up front — the gate plus one per
// concurrency level — because the ground-truth reader resolves the submodels
// once, after Prepare, and could not see a submodel created later. It points
// cfg at all of them: SubmodelIDs for the INSERT capture, SubmodelID at the
// first so whatever still expects one submodel has a real one.
func (w *PCNWorkload) Prepare(_ *matrix.BasyxAPI, cfg *Config) error {
	if w.perCell < 1 {
		return fmt.Errorf("ordering: pcn workload needs at least one submodel per cell, got %d", w.perCell)
	}
	cells := 1 + len(cfg.Concurrency)
	w.blocks = make([][]string, 0, cells)
	all := make([]string, 0, cells*w.perCell)
	for c := 0; c < cells; c++ {
		block := make([]string, 0, w.perCell)
		for k := 0; k < w.perCell; k++ {
			id := fmt.Sprintf("%s:%d:%d", w.idPrefix, c, k)
			if err := w.api.CreateSubmodel(pcnSubmodel(id, fmt.Sprintf("OrderingPCN_%d_%d", c, k))); err != nil {
				return fmt.Errorf("ordering: create pcn submodel %s: %w", id, err)
			}
			block = append(block, id)
		}
		w.blocks = append(w.blocks, block)
		all = append(all, block...)
	}
	cfg.SubmodelIDs = all
	cfg.SubmodelID = all[0]
	cfg.ElementPath = PCNElementPath
	return nil
}

// pcnSubmodel is a PCN submodel with an empty Records collection. The empty
// child list must serialise as [] — nil would be null.
func pcnSubmodel(id, idShort string) map[string]any {
	return map[string]any{
		"modelType": "Submodel",
		"id":        id,
		"idShort":   idShort,
		"semanticId": map[string]any{
			"type": "ExternalReference",
			"keys": []any{map[string]any{"type": "GlobalReference", "value": PCNSemanticID}},
		},
		"submodelElements": []any{map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   PCNRecordsIDShort,
			"value":     []any{},
		}},
	}
}

// pcnRecord is one record: a collection R<v> holding the probe Property with
// value v. xs:string because that is ManufacturerChangeID's type in the PCN
// template; the value is still a decimal integer, so the yardstick and the
// extractors parse it like every other probe value.
func pcnRecord(v int64) map[string]any {
	s := strconv.FormatInt(v, 10)
	return map[string]any{
		"modelType": "SubmodelElementCollection",
		"idShort":   "R" + s,
		"value": []any{map[string]any{
			"modelType": "Property",
			"idShort":   PCNProbeIDShort,
			"valueType": "xs:string",
			"value":     s,
		}},
	}
}

// pcnOwned lists the submodel indices session owns out of perCell when
// sessions run concurrently: session, session+sessions, … — disjoint across
// sessions and covering all perCell.
func pcnOwned(session, sessions, perCell int) []int {
	var owned []int
	for k := session; k < perCell; k += sessions {
		owned = append(owned, k)
	}
	return owned
}

// Run drives ops record POSTs over the given sessions against the next cell's
// block. Each session round-robins over the submodels it owns and waits only
// for the HTTP response, never for a broker.
//
// In closed loop (no rate) a session sends its next POST as soon as the
// previous one returned, so the write rate depends on how long the server
// takes per POST, and BaSyx Go with its outbox on takes longer than without:
// two cells of the same level then run at different rates. With a rate, POST j
// of the cell has the slot start + j/rate and goes to session j mod sessions;
// a session waits for its slot, or sends at once and counts the POST as late
// when its previous POST returned after the slot. The rate is then the same
// whichever arms run, as long as few POSTs are late (see WriteStats).
//
// Every POST is timed from sending to the server's answer.
//
// Error handling is Writer.Run's: a failed POST ends its session, the others
// finish, and the phase returns the error with no result.
func (w *PCNWorkload) Run(sessions, ops int) (PhaseResult, error) {
	if sessions < 1 {
		return PhaseResult{}, fmt.Errorf("ordering: pcn workload needs at least one session, got %d", sessions)
	}
	if ops < sessions {
		return PhaseResult{}, fmt.Errorf("ordering: %d ops over %d sessions leaves a session with no writes", ops, sessions)
	}
	if w.perCell < sessions {
		return PhaseResult{}, fmt.Errorf("ordering: pcn workload has %d submodels per cell for %d sessions — "+
			"sessions would share a submodel, and BaSyx Go can then duplicate a PCN; set ORDERING_PCN_SUBMODELS >= %d",
			w.perCell, sessions, sessions)
	}
	if ops/sessions+1 > seqSpace {
		return PhaseResult{}, fmt.Errorf("ordering: %d ops over %d sessions exceeds the per-session sequence space of %d",
			ops, sessions, seqSpace)
	}
	if w.cell >= len(w.blocks) {
		return PhaseResult{}, fmt.Errorf("ordering: pcn workload prepared %d cells, cell %d has no submodels",
			len(w.blocks), w.cell+1)
	}
	block := w.blocks[w.cell]
	w.cell++

	base := w.nextSession
	w.nextSession += sessions

	var rate float64
	if w.rateFor != nil {
		rate = w.rateFor(sessions)
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		issued   = make([]int64, 0, ops)
		requests = make([]time.Duration, 0, ops)
		late     int
		firstErr error
		// firstSend and lastSend are the earliest and the latest send start
		// over all sessions; the achieved rate is measured between them.
		firstSend, lastSend time.Time
	)
	start := w.now()
	// The slots are laid out from sched, which lies pacingLead ahead of the
	// cell's start; the phase's Duration still runs from start.
	sched := start
	if rate > 0 {
		sched = start.Add(pacingLead)
	}
	for i := 0; i < sessions; i++ {
		count := ops / sessions
		if i < ops%sessions {
			count++
		}
		owned := pcnOwned(i, sessions, len(block))
		wg.Add(1)
		go func(slot0, session, count int, owned []int) {
			defer wg.Done()
			local := make([]int64, 0, count)
			times := make([]time.Duration, 0, count)
			lateLocal := 0
			var first, last time.Time
			var err error
			for seq := 1; seq <= count; seq++ {
				if rate > 0 {
					slot := slot0 + (seq-1)*sessions
					due := sched.Add(time.Duration(float64(slot) / rate * float64(time.Second)))
					if w.now().After(due.Add(lateTolerance)) {
						lateLocal++
					} else {
						w.sleepUntil(due)
					}
				}
				v := EncodeValue(session, seq)
				target := block[owned[(seq-1)%len(owned)]]
				sent := w.now()
				if first.IsZero() {
					first = sent
				}
				last = sent
				if err = w.api.CreateElement(target, pcnRecord(v), PCNRecordsIDShort); err != nil {
					break
				}
				times = append(times, w.now().Sub(sent))
				local = append(local, v)
			}
			mu.Lock()
			issued = append(issued, local...)
			requests = append(requests, times...)
			late += lateLocal
			if !first.IsZero() && (firstSend.IsZero() || first.Before(firstSend)) {
				firstSend = first
			}
			if last.After(lastSend) {
				lastSend = last
			}
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("ordering: session %d: %w", session, err)
			}
			mu.Unlock()
		}(i, base+i, count, owned)
	}
	wg.Wait()
	if firstErr != nil {
		return PhaseResult{}, firstErr
	}
	return PhaseResult{
		Sessions: sessions, Ops: ops, Issued: issued, Duration: w.now().Sub(start),
		Requests: requests, TargetRate: rate, Late: late, SendSpan: lastSend.Sub(firstSend),
	}, nil
}
