package ordering

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/dataset"
	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// Workload is what a cell drives against the repository.
//
// The seam exists because the value sweep alone cannot exercise the parts of
// the source that resolve an element's *identity*: it writes one element that
// is never renamed and never removed, so the identity path is only ever walked
// in its easy case. Two of the three defects that reached production lived on
// the other branches, and no amount of extra concurrency on a value sweep would
// have reached them.
//
// The nested workload is a different motivation in the same seam: the identity
// path *is* its easy case, but it writes an element whose root — the dataset's
// Payload container — is a subtree as large as the whole submodel. That turns
// the read cost a publish path pays into something that scales with the
// document, which is the question the submodel-size axis is built to answer.
//
// Every workload owes the harness the same contract as the value sweep, because
// everything downstream is built on it: probe values must be globally unique
// within a run (see EncodeValue), since NewDomain, Analyze and the latency join
// all identify a commit by its value alone. A workload that repeated a value
// would not measure less, it would report nonsense.
type Workload interface {
	// Name labels the workload in results and logs.
	Name() string
	// Prepare creates whatever the workload writes to. It runs before the
	// ground-truth reader is asked to resolve the probe, so a workload may
	// build its own submodel rather than share the sweep's.
	Prepare(api *matrix.BasyxAPI, cfg *Config) error
	// Run drives ops writes over the given number of concurrent sessions.
	Run(sessions, ops int) (PhaseResult, error)
}

var (
	_ Workload  = (*Writer)(nil)
	_ Workload  = (*RenameWorkload)(nil)
	_ Workload  = (*DeleteWorkload)(nil)
	_ Workload  = (*NestedWorkload)(nil)
	_ Workload  = (*PCNWorkload)(nil)
	_ CellAware = (*RenameWorkload)(nil)
	_ CellAware = (*DeleteWorkload)(nil)
)

// CellKind tells a workload what kind of cell it is about to run, so that a
// workload whose single-shot or destructive step must land in a specific place
// in the run can plan for it. The value sweep ignores it entirely.
type CellKind int

const (
	// CellSweep is an ordinary load cell: the workload mutates as usual. It is
	// the zero value so that a caller that never sets a cell kind — a standalone
	// workload test calling Run directly — gets the ordinary behaviour.
	CellSweep CellKind = iota
	// CellGate is the single-session sanity cell. It runs before any sweep
	// cell, so a workload must keep it pure: the gate's whole point is that at
	// concurrency 1 every counter in every arm is zero, and a rename or delete
	// during the gate would make the "no race" reading a lie. It must also not
	// consume the workload's single-shot step, or the sweep that follows would
	// have nothing left to provoke.
	CellGate
	// CellSweepLast is the final sweep cell. It is where a workload that
	// destroys what it writes to is allowed to do so — after every other cell
	// has had its commits measured, so no later cell PATCHes a deleted element.
	CellSweepLast
)

// CellAware is the optional contract for a workload whose behaviour differs by
// cell kind. A workload that does not implement it runs every cell the same
// way, which is what the value sweep does.
type CellAware interface {
	SetCell(CellKind)
}

// WorkloadKind selects a workload by name (ORDERING_WORKLOAD).
type WorkloadKind string

const (
	// WorkloadValueSweep (default) is the original load: many sessions, one
	// element, values only.
	WorkloadValueSweep WorkloadKind = "value-sweep"
	// WorkloadRename writes into a collection and renames it mid-run.
	WorkloadRename WorkloadKind = "rename"
	// WorkloadDelete writes to a disposable submodel and deletes it.
	WorkloadDelete WorkloadKind = "delete"
	// WorkloadNested writes probe values to an element nested inside the
	// dataset's own Payload container, so the changed element's *root* is the
	// container whose subtree is the whole submodel.
	WorkloadNested WorkloadKind = "nested"
	// WorkloadPCN POSTs a new record into PCN submodels, the write BaSyx Go
	// turns into a Product Change Notification on its own outbox.
	WorkloadPCN WorkloadKind = "pcn"
)

// ParseWorkload maps a configuration string onto a WorkloadKind.
func ParseWorkload(s string) (WorkloadKind, error) {
	switch WorkloadKind(strings.ToLower(strings.TrimSpace(s))) {
	case WorkloadValueSweep, "":
		return WorkloadValueSweep, nil
	case WorkloadRename:
		return WorkloadRename, nil
	case WorkloadDelete:
		return WorkloadDelete, nil
	case WorkloadNested:
		return WorkloadNested, nil
	case WorkloadPCN:
		return WorkloadPCN, nil
	default:
		return "", fmt.Errorf("ordering: unknown workload %q (want %q, %q, %q, %q or %q)",
			s, WorkloadValueSweep, WorkloadRename, WorkloadDelete, WorkloadNested, WorkloadPCN)
	}
}

// NewWorkload builds the selected workload and prepares it.
//
// cfg is taken by pointer because preparation is allowed to move the probe: the
// rename workload nests it inside a collection, the delete workload puts it in
// a submodel of its own, and the nested workload drops it into the dataset's
// Payload container — and everything downstream — the ground-truth readers, the
// extractors, the MQTT topic — is named after cfg.SubmodelID and
// cfg.ElementPath. Returning a workload without updating them would point the
// yardstick at an element nothing writes to.
func NewWorkload(kind WorkloadKind, api *matrix.BasyxAPI, cfg *Config) (Workload, error) {
	var w Workload
	switch kind {
	case WorkloadRename:
		w = NewRenameWorkload(api, cfg.SubmodelID)
	case WorkloadDelete:
		w = NewDeleteWorkload(api, DeleteSubmodelID)
	case WorkloadNested:
		w = NewNestedWorkload(api, cfg.SubmodelID)
	case WorkloadPCN:
		pcn := NewPCNWorkload(api, cfg.PCNSubmodels)
		pcn.SetRate(cfg.RateFor)
		w = pcn
	default:
		w = NewWriter(api, cfg.SubmodelID, cfg.ElementPath)
	}
	if err := w.Prepare(api, cfg); err != nil {
		return nil, err
	}
	return w, nil
}

// Name identifies the value sweep — the original workload, one element, no
// identity changes.
func (w *Writer) Name() string { return "value-sweep" }

// Prepare makes sure the probe Property exists and reads zero. The sweep writes
// an element of the repository's own submodel, so there is nothing to build.
func (w *Writer) Prepare(api *matrix.BasyxAPI, cfg *Config) error {
	return ensureProbeElement(api, *cfg)
}

// ensureProbeElement makes sure the probe Property exists and is writable.
//
// A dedicated element with an integer valueType, created by the harness rather
// than picked from the dataset: every session writes the same element on
// purpose, and the encoded probe values must be lexically valid for its type.
func ensureProbeElement(api *matrix.BasyxAPI, cfg Config) error {
	if _, err := api.GetElement(cfg.SubmodelID, cfg.ElementPath); err == nil {
		return api.PatchElementValue(cfg.SubmodelID, "0", cfg.ElementPath)
	}
	if err := api.CreateElement(cfg.SubmodelID, probeProperty(lastPathSegment(cfg.ElementPath))); err != nil {
		return fmt.Errorf("create probe element %s: %w", cfg.ElementPath, err)
	}
	return api.PatchElementValue(cfg.SubmodelID, "0", cfg.ElementPath)
}

// probeProperty is the probe element's definition. xs:long because the probe
// values are session*seqSpace + seq and BaSyx validates $value against the
// declared type.
func probeProperty(idShort string) map[string]any {
	return map[string]any{
		"modelType": "Property",
		"idShort":   idShort,
		"valueType": "xs:long",
		"value":     "0",
	}
}

// probeBEEIDShort is the fixed idShort of the BasicEventElement created for
// the bridge arm, so ensureProbeBEE can check for it idempotently across
// repeated runs against the same submodel.
const probeBEEIDShort = "OrderingProbeBEE"

// ensureProbeBEE makes sure a BasicEventElement observing the probe Property
// exists, so cmd/bridge's BasicEventElementRouter routes its events at all —
// the bridge only routes elements a BasicEventElement observes, and the
// synthetic dataset seeds none.
//
// direction/state use the spec-conformant lowercase enum values
// ("output"/"on", AAS Part 1 V3): BaSyx Go rejects the uppercase Java
// constant names some older fixtures used ("Expected a string representation
// of Direction, but got OUTPUT"), while BaSyx Java tolerates either — see
// evaluation/matrix/bridge_harness_test.go's beeToJSON, whose JSON shape this
// mirrors (that helper is test-file-only in a different package and assumes
// an in-process bridge lifecycle, so it is not imported directly here).
func ensureProbeBEE(api *matrix.BasyxAPI, cfg Config) error {
	// The BEE observes a top-level Property. A nested probe would not match it:
	// the sources report the probe's change at its own nested path (and before
	// element granularity at its container), neither of which a top-level
	// registration observes. The bridge arm would then deliver nothing and read
	// as total loss, so it is refused instead.
	if strings.Contains(cfg.ElementPath, ".") {
		return fmt.Errorf("bridge arm: probe %q is nested, but the probe BasicEventElement observes a top-level property only", cfg.ElementPath)
	}
	if _, err := api.GetElement(cfg.SubmodelID, probeBEEIDShort); err == nil {
		return nil
	}
	leaf := cfg.ElementPath
	bee := map[string]any{
		"modelType":    "BasicEventElement",
		"idShort":      probeBEEIDShort,
		"direction":    "output",
		"state":        "on",
		"messageTopic": cfg.BridgeTopic,
		"observed": map[string]any{
			"type": "ModelReference",
			"keys": []map[string]any{
				{"type": "Submodel", "value": cfg.SubmodelID},
				{"type": "Property", "value": leaf},
			},
		},
	}
	if err := api.CreateElement(cfg.SubmodelID, bee); err != nil {
		return fmt.Errorf("create probe BasicEventElement: %w", err)
	}
	return nil
}

// RenameWorkload writes probe values to an element nested inside a collection
// and renames the collection while the writes are in flight.
//
// The expectation it establishes is exact and is the point of the whole
// exercise: every committed value must arrive under the path its *own* commit
// wrote it to. Values committed before the rename belong to the old path,
// values after it to the new one, and a source that resolves addresses by
// asking the database when it gets round to the event will put the pre-rename
// backlog under the post-rename name.
//
// Nested rather than top-level because renaming the probe itself would change
// the element the harness identifies it by. Renaming its container moves the
// path while leaving the leaf idShort — the handle everything else uses —
// untouched.
type RenameWorkload struct {
	api        *matrix.BasyxAPI
	submodelID string
	// collection and renamedTo are the container's idShort before and after.
	collection string
	renamedTo  string
	// leaf is the probe Property's own idShort, unchanged throughout.
	leaf string

	nextSession int
	// renamedAt is when the rename call returned, so the analysis can tell
	// before from after. Zero until Run has performed one.
	renamedAt time.Time
	// cellKind is which kind of cell the current Run is, set by the harness
	// before each call. It decides whether the rename fires at all.
	cellKind CellKind
}

// Default names for the rename workload's own structure. They are the
// harness's, not the dataset's: the workload rewrites and re-creates them, and
// doing that to an element someone else seeded would corrupt the repository
// rather than measure it.
const (
	RenameCollectionIDShort = "OrderingNest"
	// RenameProbeIDShort is the probe Property inside the collection.
	RenameProbeIDShort = "OrderingProbe"
)

// NewRenameWorkload returns a workload that writes into a collection and
// renames it mid-run.
func NewRenameWorkload(api *matrix.BasyxAPI, submodelID string) *RenameWorkload {
	return &RenameWorkload{
		api:        api,
		submodelID: submodelID,
		collection: RenameCollectionIDShort,
		renamedTo:  RenameCollectionIDShort + "Renamed",
		leaf:       RenameProbeIDShort,
	}
}

func (w *RenameWorkload) Name() string { return string(WorkloadRename) }

// SetCell records which kind of cell the harness is about to run. The rename
// fires in the first ordinary sweep cell and is skipped in the gate — see Run.
func (w *RenameWorkload) SetCell(kind CellKind) { w.cellKind = kind }

// ElementPath is the probe's path as of now — the collection's current name
// plus the leaf. It moves when the rename does.
func (w *RenameWorkload) ElementPath() string {
	return w.collection + "." + w.leaf
}

// RenamedAt reports when the rename committed, or the zero time if none has
// happened yet. The analysis needs it to separate the commits that belong to
// the old path from those that belong to the new.
func (w *RenameWorkload) RenamedAt() time.Time { return w.renamedAt }

// Prepare builds the collection and the probe inside it, resetting both if a
// previous run left them behind. cfg.ElementPath is pointed at the nested probe
// so the ground-truth readers and the extractors resolve the same element.
func (w *RenameWorkload) Prepare(api *matrix.BasyxAPI, cfg *Config) error {
	// A previous run may have left the collection under either name. Both are
	// removed rather than reused: the run's own values must be the only ones on
	// the element, and a leftover carries whatever the last run wrote.
	for _, name := range []string{w.collection, w.renamedTo} {
		if _, err := api.GetElement(w.submodelID, name); err == nil {
			if err := api.DeleteElement(w.submodelID, name); err != nil {
				return fmt.Errorf("ordering: clear leftover collection %s: %w", name, err)
			}
		}
	}
	collection := map[string]any{
		"modelType": "SubmodelElementCollection",
		"idShort":   w.collection,
		"value":     []any{probeProperty(w.leaf)},
	}
	if err := api.CreateElement(w.submodelID, collection); err != nil {
		return fmt.Errorf("ordering: create rename collection %s: %w", w.collection, err)
	}
	cfg.ElementPath = w.ElementPath()
	return nil
}

// Run drives the writes and performs the rename at the halfway point.
//
// The rename runs concurrently with the writes, not between two quiet phases: a
// backlog that a rename overtakes is the situation being measured, and pausing
// the load around the rename would remove exactly the commits that can be
// misaddressed.
func (w *RenameWorkload) Run(sessions, ops int) (PhaseResult, error) {
	if sessions < 1 {
		return PhaseResult{}, fmt.Errorf("ordering: rename workload needs at least one session, got %d", sessions)
	}
	if ops < sessions {
		return PhaseResult{}, fmt.Errorf("ordering: %d ops over %d sessions leaves a session with no writes", ops, sessions)
	}

	base := w.nextSession
	w.nextSession += sessions

	// The rename is a single-shot step. It fires in the first ordinary sweep
	// cell and is skipped in the gate and in later sweep cells: the gate must
	// stay pure or its "no race at concurrency 1" reading is a lie, and a
	// second rename would be a no-op that simply consumed the run's step in
	// the wrong cell.
	renamePending := w.cellKind != CellGate && w.collection != w.renamedTo

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		issued   = make([]int64, 0, ops)
		firstErr error
		// path is read by every session and rewritten by the renamer, so it is
		// guarded: the sessions must start addressing the new name as soon as
		// the rename lands, or their PATCHes would 404 for the rest of the run
		// and the phase would fail instead of being measured.
		pathMu sync.RWMutex
		path   = w.ElementPath()
	)

	start := time.Now()
	// The rename fires once the load is under way. Halfway through by write
	// count is not available without coordinating the sessions, so it is halfway
	// by count of *completed* writes, tracked with a counter the sessions bump.
	var written int64
	var writtenMu sync.Mutex
	// fireCount is the write count at the moment the rename was decided. It is
	// what the halfway predicate really answered, and it is checked after the
	// phase to make sure the load was still in flight when the rename landed.
	var fireCount int64
	if renamePending {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				writtenMu.Lock()
				n := written
				writtenMu.Unlock()
				if n*2 >= int64(ops) {
					break
				}
				// The load is the clock here; a fixed sleep would fire the rename
				// before the first write at high op counts and after the last at
				// low ones.
				time.Sleep(5 * time.Millisecond)
				if time.Since(start) > 10*time.Minute {
					break
				}
			}
			writtenMu.Lock()
			fireCount = written
			writtenMu.Unlock()
			// Sessions read path under RLock and PATCH under it (see below).
			// Taking the write lock here, before the rename's GET+PUT, means a
			// session can neither read the old path while the PUT is in flight
			// nor start a PATCH that would land after the server flipped the
			// name. That closes the window in which a session would 404 because
			// it read before and wrote after — the race that would fail the
			// phase for the wrong reason.
			pathMu.Lock()
			if err := w.rename(); err != nil {
				pathMu.Unlock()
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			path = w.ElementPath()
			pathMu.Unlock()
		}()
	}

	for i := 0; i < sessions; i++ {
		count := ops / sessions
		if i < ops%sessions {
			count++
		}
		wg.Add(1)
		go func(session, count int) {
			defer wg.Done()
			local := make([]int64, 0, count)
			var err error
			for seq := 1; seq <= count; seq++ {
				v := EncodeValue(session, seq)
				// The lock spans the PATCH, not just the read: the path is only
				// safe to PATCH with if the rename cannot land in between, and
				// it is exactly that gap the write lock above closes.
				pathMu.RLock()
				err = w.api.PatchElementValue(w.submodelID, strconv.FormatInt(v, 10), path)
				pathMu.RUnlock()
				if err != nil {
					break
				}
				local = append(local, v)
				writtenMu.Lock()
				written++
				writtenMu.Unlock()
			}
			mu.Lock()
			issued = append(issued, local...)
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("ordering: session %d: %w", session, err)
			}
			mu.Unlock()
		}(base+i, count)
	}
	wg.Wait()
	if firstErr != nil {
		return PhaseResult{}, firstErr
	}
	if renamePending {
		if w.renamedAt.IsZero() {
			return PhaseResult{}, fmt.Errorf("ordering: the rename never ran — the phase measured nothing it was written for")
		}
		if fireCount >= int64(ops) {
			return PhaseResult{}, fmt.Errorf("ordering: the rename fired only after all %d writes had completed (it saw %d) — "+
				"no commit landed after the rename and the phase measured no misaddressing at all", ops, fireCount)
		}
	}
	return PhaseResult{Sessions: sessions, Ops: ops, Issued: issued, Duration: time.Since(start)}, nil
}

// rename replaces the collection under its new idShort.
//
// There is no rename operation in the AAS API, so it is a GET followed by a PUT
// with the idShort changed. On BaSyx Go that PUT is a DELETE + INSERT inside one
// transaction, so the children come back under fresh surrogate keys — which the
// PostgreSQL ground-truth reader is built to follow, and which is itself part of
// what makes this workload worth running.
func (w *RenameWorkload) rename() error {
	if w.collection == w.renamedTo {
		return nil
	}
	current, err := w.api.GetElement(w.submodelID, w.collection)
	if err != nil {
		return fmt.Errorf("ordering: read collection before rename: %w", err)
	}
	current["idShort"] = w.renamedTo
	if err := w.api.PutElement(w.submodelID, current, w.collection); err != nil {
		return fmt.Errorf("ordering: rename collection %s to %s: %w", w.collection, w.renamedTo, err)
	}
	// A rename the server silently ignored — an implementation that only
	// patches the fields it diffs, or that rejects an idShort change without
	// erroring — would leave the workload writing to a name that was never
	// created. Every commit of the second half would then PATCH a 404 and fail
	// the phase for the wrong reason, so the new name is verified to exist
	// before the path is flipped.
	if _, err := w.api.GetElement(w.submodelID, w.renamedTo); err != nil {
		return fmt.Errorf("ordering: verify renamed collection %s: %w", w.renamedTo, err)
	}
	w.collection = w.renamedTo
	w.renamedAt = time.Now()
	return nil
}

// DeleteWorkload writes probe values to an element of its own submodel and then
// deletes that submodel while the writes are still draining.
//
// The expectation is the weaker but sharper one: every value committed before
// the delete must arrive. A source that resolves an element's owner by querying
// the database finds nothing once the cascade has removed the rows, and drops
// the event — the commit is in the log, the event never appears, and the loss
// is indistinguishable from a broker problem unless the workload that provokes
// it exists.
//
// It destroys what it writes to, so it builds its own submodel. Sharing the
// sweep's probe would take the rest of the run's element with it.
type DeleteWorkload struct {
	api        *matrix.BasyxAPI
	submodelID string
	leaf       string

	nextSession int
	deletedAt   time.Time
	// cellKind is which kind of cell the current Run is, set by the harness
	// before each call. Only the last sweep cell deletes.
	cellKind CellKind
}

// NewDeleteWorkload returns a workload that writes to a disposable submodel and
// deletes it mid-run. submodelID must be the workload's own — Prepare creates
// it, and Run destroys it.
func NewDeleteWorkload(api *matrix.BasyxAPI, submodelID string) *DeleteWorkload {
	return &DeleteWorkload{api: api, submodelID: submodelID, leaf: DeleteProbeIDShort}
}

// DeleteSubmodelID and DeleteProbeIDShort name the disposable submodel and its
// probe. A dedicated identifier, never the repository's own: the workload
// deletes it.
const (
	DeleteSubmodelID   = "urn:aas-stream-adapter:ordering:disposable"
	DeleteProbeIDShort = "OrderingProbe"
)

func (w *DeleteWorkload) Name() string { return string(WorkloadDelete) }

// SetCell records which kind of cell the harness is about to run. The submodel
// is deleted only in the last sweep cell — see Run.
func (w *DeleteWorkload) SetCell(kind CellKind) { w.cellKind = kind }

// DeletedAt reports when the submodel delete returned, or the zero time if none
// has happened yet.
func (w *DeleteWorkload) DeletedAt() time.Time { return w.deletedAt }

// Prepare creates the disposable submodel with the probe inside it and points
// the configuration at both.
func (w *DeleteWorkload) Prepare(api *matrix.BasyxAPI, cfg *Config) error {
	// Deleted first: a previous run that failed before its own delete would
	// leave the submodel behind holding that run's values.
	if err := api.DeleteSubmodel(w.submodelID); err != nil {
		return fmt.Errorf("ordering: clear leftover disposable submodel: %w", err)
	}
	submodel := map[string]any{
		"modelType":        "Submodel",
		"id":               w.submodelID,
		"idShort":          "OrderingDisposable",
		"submodelElements": []any{probeProperty(w.leaf)},
	}
	if err := api.CreateSubmodel(submodel); err != nil {
		return fmt.Errorf("ordering: create disposable submodel: %w", err)
	}
	cfg.SubmodelID = w.submodelID
	cfg.ElementPath = w.leaf
	return nil
}

// Run drives the writes to completion and, in the last sweep cell, deletes the
// submodel.
//
// After the writes, not during them: a delete racing the PATCHes would fail
// sessions with 404s, and a phase that errors is not scored at all — the loss
// this is looking for would never be measured. Deleting immediately after the
// last write still leaves the source's backlog undrained, which is the
// condition that matters.
//
// The delete is the terminal action of the whole run, not of this cell: every
// cell writes to the same disposable submodel, and deleting it after the first
// one would make the next cell's PATCHes 404 and fail the phase for reasons
// the workload exists to rule out. So only the harness's CellSweepLast cell
// deletes; the gate and the earlier sweep cells just write. A standalone call
// that never sets a cell kind also just writes, leaving the submodel in place
// for whoever called it to inspect.
func (w *DeleteWorkload) Run(sessions, ops int) (PhaseResult, error) {
	writer := &Writer{
		api:         w.api,
		submodelID:  w.submodelID,
		elementPath: w.leaf,
		nextSession: w.nextSession,
	}
	phase, err := writer.Run(sessions, ops)
	if err != nil {
		return PhaseResult{}, err
	}
	w.nextSession = writer.nextSession

	if w.cellKind == CellSweepLast {
		if err := w.api.DeleteSubmodel(w.submodelID); err != nil {
			return PhaseResult{}, fmt.Errorf("ordering: delete the probe's submodel: %w", err)
		}
		w.deletedAt = time.Now()
	}
	return phase, nil
}

// NestedWorkload writes probe values to an element nested inside the dataset's
// own Payload container.
//
// It exists for the submodel-size axis of the commit-to-broker measurement
// (see NestedProbeIDShort): the value sweep's probe is a top-level element, so
// a publish path that resolves an element's address by reading its *root*
// subtree never pays for the document's size. Nested inside the Payload
// container — the collection that grows the submodel to its target size — the
// probe's root *is* the container, and reconstructing the changed element
// requires reading that whole subtree. On PostgreSQL the cost then scales with
// the submodel wherever the changed element sits; on MongoDB the change stream
// carries the whole document regardless of placement, so the two placements at
// one size separate "costs the element" from "costs the document".
type NestedWorkload struct {
	api        *matrix.BasyxAPI
	submodelID string
	leaf       string

	nextSession int
}

// NestedProbeIDShort is the probe Property's idShort inside the Payload
// container. The container itself is the dataset's own (dataset.PayloadContainer)
// — never renamed and never replaced, because the whole point of the placement
// is that the probe's root is the dataset's, not the harness's.
const NestedProbeIDShort = "OrderingProbe"

// NewNestedWorkload returns a workload whose probe lives at
// Payload.OrderingProbe in the given submodel.
func NewNestedWorkload(api *matrix.BasyxAPI, submodelID string) *NestedWorkload {
	return &NestedWorkload{api: api, submodelID: submodelID, leaf: NestedProbeIDShort}
}

func (w *NestedWorkload) Name() string { return string(WorkloadNested) }

// ElementPath is the probe's address: the dataset's Payload container plus the
// probe's own idShort.
func (w *NestedWorkload) ElementPath() string {
	return dataset.PayloadContainer + "." + w.leaf
}

// Prepare makes sure the probe exists inside the dataset's Payload container,
// reads zero, and points cfg.ElementPath at it so the ground truth, the
// extractors and the MQTT topic resolve the nested element.
func (w *NestedWorkload) Prepare(api *matrix.BasyxAPI, cfg *Config) error {
	if err := ensureNestedProbe(api, *cfg); err != nil {
		return err
	}
	cfg.ElementPath = w.ElementPath()
	return nil
}

// Run drives the same value sweep as the writer, against the nested element.
func (w *NestedWorkload) Run(sessions, ops int) (PhaseResult, error) {
	writer := &Writer{
		api:         w.api,
		submodelID:  w.submodelID,
		elementPath: w.ElementPath(),
		nextSession: w.nextSession,
	}
	phase, err := writer.Run(sessions, ops)
	if err != nil {
		return PhaseResult{}, err
	}
	w.nextSession = writer.nextSession
	return phase, nil
}

// ensureNestedProbe makes sure the probe Property exists inside the dataset's
// Payload container and reads zero. The probe is always NestedProbeIDShort —
// the placement's leaf is part of the workload's contract, not of
// ORDERING_ELEMENT, which names the top-level probe and has no meaning here.
//
// The dataset always grows a Payload container to reach its target size (see
// dataset/generate.go), so on a properly seeded repository the probe is
// created as a child of the existing container — never as a replacement of it,
// which would shrink the submodel instead of nesting inside it. A repository
// whose base submodel already met its size target may carry no container at
// all; one is then created holding the probe alone, so the placement degrades
// to "a collection with one child" rather than failing the run.
func ensureNestedProbe(api *matrix.BasyxAPI, cfg Config) error {
	container := dataset.PayloadContainer
	leaf := NestedProbeIDShort
	probe := probeProperty(leaf)

	// Fast path: a previous run left the probe in place. Reset it and go.
	if _, err := api.GetElement(cfg.SubmodelID, container, leaf); err == nil {
		return api.PatchElementValue(cfg.SubmodelID, "0", container, leaf)
	}
	// Direct nested create. Support differs between the runtimes, so failure
	// falls back to a read-modify-write of the container below. The error is
	// kept: if the fallback also fails it may be the truer diagnosis (the
	// container may well exist — see the "create payload container" error).
	var createErr error
	if err := api.CreateElement(cfg.SubmodelID, probe, container); err == nil {
		return api.PatchElementValue(cfg.SubmodelID, "0", container, leaf)
	} else {
		createErr = err
	}

	coll, err := api.GetElement(cfg.SubmodelID, container)
	if err != nil {
		// No container: create one with the probe inside.
		collection := map[string]any{
			"modelType": "SubmodelElementCollection",
			"idShort":   container,
			"value":     []any{probe},
		}
		if err := api.CreateElement(cfg.SubmodelID, collection); err != nil {
			return fmt.Errorf("ordering: create payload container %s: %w (nested create had failed: %v)", container, err, createErr)
		}
		return api.PatchElementValue(cfg.SubmodelID, "0", container, leaf)
	}
	value, appended, err := appendProbeToCollection(coll["value"], probe)
	if err != nil {
		return fmt.Errorf("ordering: append probe to %s: %w (nested create had failed: %v)", container, err, createErr)
	}
	if appended {
		coll["value"] = value
		if err := api.PutElement(cfg.SubmodelID, coll, container); err != nil {
			return fmt.Errorf("ordering: write %s with the probe appended: %w (nested create had failed: %v)", container, err, createErr)
		}
	}
	return api.PatchElementValue(cfg.SubmodelID, "0", container, leaf)
}

// appendProbeToCollection returns the container's child list with probe present
// exactly once, and whether it had to be appended. Idempotent: a child already
// carrying the probe's idShort is left alone, so a Prepare re-run after a
// partially failed nested create cannot duplicate the probe.
func appendProbeToCollection(value any, probe map[string]any) ([]any, bool, error) {
	children, ok := value.([]any)
	if !ok {
		return nil, false, fmt.Errorf("ordering: collection child list is %T, want []any", value)
	}
	leaf, _ := probe["idShort"].(string)
	for _, child := range children {
		if m, ok := child.(map[string]any); ok && m["idShort"] == leaf {
			return children, false, nil
		}
	}
	// Cloned so the append cannot write past children's length into a backing
	// array the caller still owns — the function promises to return a new list,
	// not to touch the caller's.
	return append(slices.Clone(children), probe), true, nil
}
