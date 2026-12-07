package ordering

import (
	"fmt"
	"strconv"
	"sync"
	"time"
)

// patcher is the slice of matrix.BasyxAPI the writer needs.
type patcher interface {
	PatchElementValue(submodelID string, value any, path ...string) error
}

// seqSpace is the per-session sequence space. A value is
// session*seqSpace + seq, which makes it monotonic within a session and unique
// across sessions while staying a plain decimal integer — the probe element
// has an integer valueType and BaSyx validates $value lexically.
//
// Uniqueness is not cosmetic. It is what lets every broker event be attributed
// to exactly one commit, which is the precondition for counting loss and
// duplication at all; and it rules out MongoDB's no-op suppression, which
// drops a write whose result is byte-identical to the stored document and
// would otherwise silently remove commits from the ground truth.
const seqSpace = 1_000_000

// EncodeValue renders the probe value for the seq-th write of a session.
// seq starts at 1.
func EncodeValue(session, seq int) int64 {
	return int64(session)*seqSpace + int64(seq)
}

// DecodeValue is EncodeValue's inverse — which session issued the write, and
// where in that session's sequence it sat.
func DecodeValue(v int64) (session, seq int) {
	return int(v / seqSpace), int(v % seqSpace)
}

// PhaseResult is what one load phase issued.
type PhaseResult struct {
	// Sessions is the number of concurrent writers.
	Sessions int
	// Ops is the number of writes requested.
	Ops int
	// Issued holds every value the API accepted. It is the run's value
	// domain: an event carrying anything else did not come from this load.
	Issued []int64
	// Duration is the wall-clock time the phase took.
	Duration time.Duration
	// Requests holds each write's time from sending it to the server's
	// answer, for workloads that time their writes (pcn). Nil otherwise.
	Requests []time.Duration
	// TargetRate is the phase's fixed write rate in writes per second, zero
	// for closed loop.
	TargetRate float64
	// Late counts writes that started more than lateTolerance after their
	// slot (see WriteStats).
	Late int
	// SendSpan is the time from the first to the last send start of the
	// timed writes, over all sessions. The achieved rate is measured over it
	// rather than over Duration, which also holds the last write's answer.
	SendSpan time.Duration
}

// Writer drives concurrent PATCHes at a single submodel element.
//
// One element, not a working set: the sessions must actually contend, because
// contention is what the dual-write publisher is being tested against. A
// working set would spread the load and make even a broken publisher look
// correct.
type Writer struct {
	api         patcher
	submodelID  string
	elementPath string
	// nextSession is the first session id the next phase hands out. Phases
	// take disjoint blocks so that no value is ever reused within a run: the
	// sweep drives one phase per concurrency level against the same topics,
	// and a value repeated across levels could not be attributed to a cell.
	nextSession int
}

// NewWriter returns a Writer aimed at one element.
func NewWriter(api patcher, submodelID, elementPath string) *Writer {
	return &Writer{api: api, submodelID: submodelID, elementPath: elementPath}
}

// Run drives ops writes spread over the given number of concurrent sessions
// and returns the values it issued.
//
// A PATCH error ends the session that hit it — the other sessions run to
// completion, because stopping them mid-flight would leave the brokers with a
// half-drained load — and Run then returns the error with no result at all. A
// partially failed phase must not be scored: its missing writes would appear
// as event loss and be indistinguishable from the defect being measured.
//
// Not safe for concurrent use: consecutive phases must see the session
// counter advance in order.
func (w *Writer) Run(sessions, ops int) (PhaseResult, error) {
	if sessions < 1 {
		return PhaseResult{}, fmt.Errorf("ordering: write phase needs at least one session, got %d", sessions)
	}
	if ops < sessions {
		return PhaseResult{}, fmt.Errorf("ordering: %d ops over %d sessions leaves a session with no writes", ops, sessions)
	}
	perSession := ops/sessions + 1
	if perSession > seqSpace {
		return PhaseResult{}, fmt.Errorf("ordering: %d ops over %d sessions exceeds the per-session sequence space of %d",
			ops, sessions, seqSpace)
	}

	base := w.nextSession
	w.nextSession += sessions

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		issued   = make([]int64, 0, ops)
		firstErr error
	)
	start := time.Now()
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
				if err = w.api.PatchElementValue(w.submodelID, strconv.FormatInt(v, 10), w.elementPath); err != nil {
					break
				}
				local = append(local, v)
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
	return PhaseResult{Sessions: sessions, Ops: ops, Issued: issued, Duration: time.Since(start)}, nil
}
