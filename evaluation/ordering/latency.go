package ordering

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/writepath"
)

// Latency is one arm's commit-to-broker distribution for one cell.
//
// The quantity is *broker arrival minus arrival at the ground-truth reader*,
// both stamped on the host clock in this process (see TruthEntry). It is not
// the true commit-to-broker interval: the ground-truth reader has its own delay
// between the commit and its receipt of the log record, and that delay is
// subtracted out of every sample. Every figure here therefore under-reports the
// true interval, by the same amount for both arms of a run. ReaderLag is what
// bounds the size of that under-report.
//
// Samples are signed, and negative ones are kept rather than clamped. An
// in-request publisher writes and publishes inside the request, so its event can
// reach the broker before the commit it describes is even readable from the log
// — a negative sample is that publisher being *earlier* than the yardstick, and
// clamping it at zero would erase precisely the advantage the comparison is
// meant to show.
type Latency struct {
	// Samples is how many commits were matched to a first arrival, which is the
	// population the percentiles are drawn from.
	Samples int `json:"samples"`
	// P50, P95, P99, Min and Max describe the sample distribution.
	P50 time.Duration `json:"-"`
	P95 time.Duration `json:"-"`
	P99 time.Duration `json:"-"`
	Min time.Duration `json:"-"`
	Max time.Duration `json:"-"`
	// The same five in milliseconds, which is what the result files carry: a
	// nanosecond integer is unit-ambiguous on the wire and unreadable by eye.
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MinMs float64 `json:"min_ms"`
	MaxMs float64 `json:"max_ms"`
	// Negative counts samples in which the event arrived before the ground
	// truth saw the commit. Expected and informative for an in-request
	// publisher; on the CDC arm it would mean the adapter beat an independent
	// reader of the same log to it, which is possible but worth seeing.
	//
	// One place where the CDC arm does beat the reader is the first commits a
	// fresh replication stream decodes. The reader can receive those commits in
	// one burst, tens of milliseconds late, all with one receipt instant (seen
	// on PostgreSQL: six commits at one instant, reader lag 46 ms falling to the
	// steady 3 to 4 ms), while the arm's own stream is already warm. An
	// arm that delivers the first commit faster than that burst arrives scores
	// a negative sample. The stream is fresh at the sanity gate, and the gate's
	// latency is reported but never aggregated (AggregateLatency reads only
	// whether the gate was clean), so the measured cells are not affected.
	Negative int `json:"negative"`
	// Unmatched counts committed values that no event carried, so no sample
	// could be taken. It is the same population as Defects.Lost and is repeated
	// here so a latency figure can be read without cross-referencing: a small
	// sample count next to a large Unmatched is a distribution over survivors,
	// not over commits.
	Unmatched int `json:"unmatched"`
	// Duplicates counts arrivals after the first for a value. Only the first
	// arrival is sampled — a re-read publisher republishes the winner's value,
	// and timing the republication would credit the publisher with delivering a
	// commit it never delivered.
	Duplicates int `json:"duplicates"`
	// Foreign counts events carrying a value this cell never committed. Nothing
	// pairs them, so they are dropped rather than matched to a neighbouring
	// commit; a non-zero count means the same leak Defects.Unexpected reports.
	Foreign int `json:"foreign"`
}

// ReaderLag bounds how far Latency under-reports.
//
// It is the gap between the two clock bases: the ground-truth reader's
// host-clock receipt of a commit minus the database's own instant for it. That
// gap mixes the reader's delay with the host-to-database clock offset and
// cannot separate them, which is why it is reported beside the latencies as a
// bound rather than subtracted from them as a correction.
//
// It is a property of the ground truth, so it is the same for every arm of a
// cell and is recorded once per cell rather than once per arm.
type ReaderLag struct {
	// Samples is how many commits carried a database-side instant at all. Zero
	// means the log records carried none and the bound is unavailable — not
	// that the lag is zero.
	Samples int           `json:"samples"`
	P50     time.Duration `json:"-"`
	P95     time.Duration `json:"-"`
	P50Ms   float64       `json:"p50_ms"`
	P95Ms   float64       `json:"p95_ms"`
}

// MeasureReaderLag reports the clock-basis gap over a cell's commits.
func MeasureReaderLag(truth []TruthEntry) ReaderLag {
	lags := make([]time.Duration, 0, len(truth))
	for _, e := range truth {
		if e.DBTime.IsZero() {
			continue
		}
		lags = append(lags, e.At.Sub(e.DBTime))
	}
	var rl ReaderLag
	rl.Samples = len(lags)
	rl.P50, rl.P95, _ = writepath.Percentiles(lags)
	rl.fillMillis()
	return rl
}

func (r *ReaderLag) fillMillis() {
	r.P50Ms = float64(r.P50) / float64(time.Millisecond)
	r.P95Ms = float64(r.P95) / float64(time.Millisecond)
}

// MarshalJSON and UnmarshalJSON keep the millisecond fields and the durations in
// step across a round trip, for the same reason as on Latency.
func (r ReaderLag) MarshalJSON() ([]byte, error) {
	type alias ReaderLag
	r.fillMillis()
	return json.Marshal(alias(r))
}

func (r *ReaderLag) UnmarshalJSON(data []byte) error {
	type alias ReaderLag
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*r = ReaderLag(a)
	r.P50 = time.Duration(r.P50Ms * float64(time.Millisecond))
	r.P95 = time.Duration(r.P95Ms * float64(time.Millisecond))
	return nil
}

// MeasureLatency pairs each committed value with the first event that carried
// it and reports the resulting distribution.
//
// The join is on the probe value, not on position. Probe values are globally
// unique within a run (see EncodeValue), so a value names exactly one commit and
// exactly one intended delivery; joining by position would instead pair the
// n-th commit with the n-th arrival, which is only correct when nothing was
// lost, duplicated or reordered — that is, only when there is nothing to
// measure.
//
// truth must already be restricted to this cell's own commits (SplitTruth), so
// that a foreign commit does not silently become an unmatched one.
//
// An event this arm cannot parse at all is an error, not a dropped sample: it
// points at a misconfigured arm, and shrinking the sample instead would report
// a distribution over whatever happened to decode.
// The address comparison rides along here rather than in its own pass because
// this is the only place where a commit and the event that delivered it are
// already paired: comparing addresses needs both sides of that pair, and a
// second pass would have to redo the join to get it.
func MeasureLatency(truth []TruthEntry, schema Schema, elementPath string, messages []RecordedMessage) (Latency, Addressing, error) {
	deliveries, err := extractDeliveries(schema, elementPath, messages)
	if err != nil {
		return Latency{}, Addressing{}, err
	}
	lat, addr := measureDeliveries(truth, deliveries)
	return lat, addr, nil
}

// Delivery is one probe value an arm delivered, stamped with the arrival of
// the message that delivered it. One message is one delivery for every format
// that carries a single value; an event carrying several values can be several
// deliveries, or none, depending on how the arm's events are attributed (see
// Attributor).
type Delivery struct {
	Probe
	At time.Time
}

// extractDeliveries is the extraction half of MeasureLatency: one delivery per
// message about the probe, in arrival order. Messages not about the probe are
// left out — the ordering pass already counts them as Skipped.
func extractDeliveries(schema Schema, elementPath string, messages []RecordedMessage) ([]Delivery, error) {
	deliveries := make([]Delivery, 0, len(messages))
	for i, msg := range messages {
		probe, ok, err := ExtractProbe(schema, elementPath, msg.Data)
		if err != nil {
			return nil, fmt.Errorf("ordering: latency: message %d of %d: %w", i, len(messages), err)
		}
		if !ok {
			continue
		}
		deliveries = append(deliveries, Delivery{Probe: probe, At: msg.At})
	}
	return deliveries, nil
}

// measureDeliveries is the measuring half of MeasureLatency: the join of the
// cell's commits against the deliveries, in delivery order.
func measureDeliveries(truth []TruthEntry, deliveries []Delivery) (Latency, Addressing) {
	// First commit wins for a value. Values are unique per run, so a second
	// commit of one is a harness fault rather than a case to average over —
	// SplitTruth's foreign count and the sanity gate catch it; taking the first
	// here just keeps this function total.
	//
	// The whole entry is kept, not just its timestamp: the commit's path is the
	// left-hand side of the address comparison, and it is only correct as the
	// path *that* commit wrote under.
	committed := make(map[int64]TruthEntry, len(truth))
	for _, e := range truth {
		if _, seen := committed[e.Value]; !seen {
			committed[e.Value] = e
		}
	}

	var lat Latency
	var addr Addressing
	samples := make([]time.Duration, 0, len(truth))
	matched := make(map[int64]bool, len(truth))
	for _, msg := range deliveries {
		probe := msg.Probe
		entry, isCommitted := committed[probe.Value]
		if !isCommitted {
			lat.Foreign++
			continue
		}
		if matched[probe.Value] {
			lat.Duplicates++
			continue
		}
		matched[probe.Value] = true

		switch {
		case !probe.PathKnown || entry.Path == "":
			// One side said nothing about the address, so nothing was compared.
			// Both cases end up here on purpose: an event format without an
			// address (BaSyx over MQTT) and a ground truth that could not date
			// the path are equally uncheckable, and neither may be scored as a
			// clean address.
			addr.Unverifiable++
		case probe.Path == entry.Path || firstPathSegment(probe.Path) == firstPathSegment(entry.Path):
			// The exact match is the ordinary case. The root-granularity match
			// is the workload reality: for a change inside a collection the
			// adapters address the *root* element they index by, while the
			// ground-truth readers date the full dotted path. Comparing the
			// roots keeps the two sides at the same granularity — the nested
			// probe never changes its leaf in the workloads that use it — while
			// still catching a renamed or mistargeted collection, which is the
			// defect class under test.
			addr.Checked++
		default:
			addr.Checked++
			addr.Misaddressed++
		}

		delta := msg.At.Sub(entry.At)
		if delta < 0 {
			lat.Negative++
		}
		samples = append(samples, delta)
	}
	lat.Unmatched = len(committed) - len(matched)

	lat.Samples = len(samples)
	lat.P50, lat.P95, lat.P99 = writepath.Percentiles(samples)
	for i, s := range samples {
		if i == 0 || s < lat.Min {
			lat.Min = s
		}
		if i == 0 || s > lat.Max {
			lat.Max = s
		}
	}

	lat.fillMillis()
	return lat, addr
}

// firstPathSegment returns the top-level idShort of a dotted idShort path. The
// adapters address a change inside a collection by this root element, while the
// ground-truth readers date the full dotted path; MeasureLatency compares at
// this granularity to keep the two sides comparable.
func firstPathSegment(p string) string {
	if i := strings.IndexByte(p, '.'); i >= 0 {
		return p[:i]
	}
	return p
}

// fillMillis mirrors the durations into the millisecond fields the result files
// carry. Kept in one place so a JSON figure can never disagree with the
// duration it was derived from.
func (l *Latency) fillMillis() {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	l.P50Ms, l.P95Ms, l.P99Ms = ms(l.P50), ms(l.P95), ms(l.P99)
	l.MinMs, l.MaxMs = ms(l.Min), ms(l.Max)
}

// UnmarshalJSON restores the durations from the milliseconds on the wire.
// Without it the report would read zero durations out of every result file.
func (l *Latency) UnmarshalJSON(data []byte) error {
	type alias Latency
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*l = Latency(a)
	dur := func(msValue float64) time.Duration {
		return time.Duration(msValue * float64(time.Millisecond))
	}
	l.P50, l.P95, l.P99 = dur(l.P50Ms), dur(l.P95Ms), dur(l.P99Ms)
	l.Min, l.Max = dur(l.MinMs), dur(l.MaxMs)
	return nil
}

// MarshalJSON keeps the millisecond fields in step with the durations even when
// a Latency was built by hand rather than by MeasureLatency.
func (l Latency) MarshalJSON() ([]byte, error) {
	type alias Latency
	l.fillMillis()
	return json.Marshal(alias(l))
}
