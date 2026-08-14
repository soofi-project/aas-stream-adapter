package ordering

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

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
	_ Workload = (*Writer)(nil)
	_ Workload = (*RenameWorkload)(nil)
	_ Workload = (*DeleteWorkload)(nil)
)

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
	default:
		return "", fmt.Errorf("ordering: unknown workload %q (want %q, %q or %q)",
			s, WorkloadValueSweep, WorkloadRename, WorkloadDelete)
	}
}

// NewWorkload builds the selected workload and prepares it.
//
// cfg is taken by pointer because preparation is allowed to move the probe: the
// rename workload nests it inside a collection and the delete workload puts it
// in a submodel of its own, and everything downstream — the ground-truth
// readers, the extractors, the MQTT topic — is named after cfg.SubmodelID and
// cfg.ElementPath. Returning a workload without updating them would point the
// yardstick at an element nothing writes to.
func NewWorkload(kind WorkloadKind, api *matrix.BasyxAPI, cfg *Config) (Workload, error) {
	var w Workload
	switch kind {
	case WorkloadRename:
		w = NewRenameWorkload(api, cfg.SubmodelID)
	case WorkloadDelete:
		w = NewDeleteWorkload(api, DeleteSubmodelID)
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

func (w *RenameWorkload) Name() string { return "rename-under-load" }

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
	currentPath := func() string {
		pathMu.RLock()
		defer pathMu.RUnlock()
		return path
	}

	start := time.Now()
	// The rename fires once the load is under way. Halfway through by write
	// count is not available without coordinating the sessions, so it is halfway
	// by count of *completed* writes, tracked with a counter the sessions bump.
	var written int64
	var writtenMu sync.Mutex
	renameDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(renameDone)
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
		if err := w.rename(); err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return
		}
		pathMu.Lock()
		path = w.ElementPath()
		pathMu.Unlock()
	}()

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
				if err = w.api.PatchElementValue(w.submodelID, strconv.FormatInt(v, 10), currentPath()); err != nil {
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
	if w.renamedAt.IsZero() {
		return PhaseResult{}, fmt.Errorf("ordering: the rename never ran — the phase measured nothing it was written for")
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
	current, err := w.api.GetElement(w.submodelID, w.collection)
	if err != nil {
		return fmt.Errorf("ordering: read collection before rename: %w", err)
	}
	current["idShort"] = w.renamedTo
	if err := w.api.PutElement(w.submodelID, current, w.collection); err != nil {
		return fmt.Errorf("ordering: rename collection %s to %s: %w", w.collection, w.renamedTo, err)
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

func (w *DeleteWorkload) Name() string { return "delete-under-load" }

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

// Run drives the writes to completion and then deletes the submodel.
//
// After the writes, not during them: a delete racing the PATCHes would fail
// sessions with 404s, and a phase that errors is not scored at all — the loss
// this is looking for would never be measured. Deleting immediately after the
// last write still leaves the source's backlog undrained, which is the
// condition that matters.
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

	if err := w.api.DeleteSubmodel(w.submodelID); err != nil {
		return PhaseResult{}, fmt.Errorf("ordering: delete the probe's submodel: %w", err)
	}
	w.deletedAt = time.Now()
	return phase, nil
}
