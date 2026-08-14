package ordering

// Defects is the verdict on one arm of one run: how the broker's event
// sequence departs from the database's commit sequence.
//
// Three defect classes are counted, not one. The intuition that dual-write
// only reorders events is wrong for BaSyx: its repository features re-read the
// element after the write and publish whatever they find, so a value that lost
// the race is never published at all and the winner's value is published twice.
// That is loss plus duplication on top of reordering, and collapsing the three
// into an inversion rate would hide most of the damage.
type Defects struct {
	// TruthEvents is the number of commits observed on the change stream.
	TruthEvents int
	// ObservedEvents is the number of events read off the broker.
	ObservedEvents int
	// Matched is the number of distinct values present in both sequences —
	// the population the ordering comparison is drawn from.
	Matched int
	// ComparablePairs is the number of value pairs present in both sequences,
	// i.e. Matched*(Matched-1)/2. Pairs involving a lost value are not
	// comparable and are excluded rather than counted as ordered.
	ComparablePairs int
	// InvertedPairs is the number of comparable pairs the broker ordered
	// against the commit order.
	InvertedPairs int
	// InversionRate is InvertedPairs/ComparablePairs, or 0 when nothing is
	// comparable.
	InversionRate float64
	// Lost is the multiset deficit: values committed more often than
	// published. A committed value that never reaches the broker counts once.
	Lost int
	// Stale is the multiset excess: values published more often than
	// committed. A value published k times but committed once counts k-1.
	Stale int
	// Unexpected counts events carrying a value that was never committed at
	// all. Structurally impossible for a re-read publisher, so a non-zero
	// value means the measurement is leaking — a foreign writer on the target
	// element, or a topic still holding a previous run's messages. It is kept
	// apart from Stale so that a broken setup cannot be mistaken for a
	// dual-write defect.
	Unexpected int

	// Misaddressed counts events that delivered a committed value under an
	// idShort path other than the one that value's commit wrote it to.
	//
	// A defect class of its own, and the reason this harness gained an address
	// comparison at all: an event carrying the right value at the right time
	// under the wrong address is indistinguishable from a correct event to any
	// check that only looks at values, and three such defects survived to
	// production on exactly that blind spot. A consumer that routes on the
	// address — which is what the address is for — applies the change to the
	// wrong element.
	//
	// Misaddressed events are still counted as delivered and still contribute
	// their latency sample: they arrived, at a measurable time, at the wrong
	// place. Excluding them would flatter the latency figures by removing the
	// events of exactly the configuration under suspicion.
	Misaddressed int
	// AddressChecked is how many matched events had an address on both sides
	// and could therefore be compared. It is Misaddressed' denominator.
	AddressChecked int
	// AddressUnverifiable counts matched events whose format carried no address
	// at all, so no comparison was possible — the BaSyx MQTT arm, whose body is
	// the bare element and whose address lives in the topic.
	//
	// Reported rather than folded into either outcome: "not checked" must not
	// read as "checked and clean", or the one arm blind to misaddressing would
	// be the one that reports none of it.
	AddressUnverifiable int
}

// Addressing is the address comparison's tally for one arm, produced by the
// latency join (where commit and event are already paired) and merged into
// Defects, where it belongs — a wrong address is a defect, not a distribution.
type Addressing struct {
	Checked      int
	Misaddressed int
	Unverifiable int
}

// withAddressing returns d carrying the address tally.
func (d Defects) withAddressing(a Addressing) Defects {
	d.Misaddressed = a.Misaddressed
	d.AddressChecked = a.Checked
	d.AddressUnverifiable = a.Unverifiable
	return d
}

// NewDomain is the set of values one load phase issued. Every commit and every
// event of that phase must carry one of them.
func NewDomain(issued []int64) map[int64]bool {
	domain := make(map[int64]bool, len(issued))
	for _, v := range issued {
		domain[v] = true
	}
	return domain
}

// SplitTruth separates a commit sequence into the phase's own commits, in
// order, and a count of commits carrying a value the phase never issued.
//
// A foreign commit means something other than this harness wrote to the probe
// element. Left in the ground truth it would appear in neither arm and inflate
// the loss count of both, so it is separated out and reported instead of
// silently averaged into the result.
func SplitTruth(truth []int64, domain map[int64]bool) (own []int64, foreign int) {
	own = make([]int64, 0, len(truth))
	for _, v := range truth {
		if domain[v] {
			own = append(own, v)
			continue
		}
		foreign++
	}
	return own, foreign
}

// SplitTruthEntries is SplitTruth over timestamped entries. The latency join
// needs the timestamps of the phase's *own* commits, and filtering after the
// fact on a second pass would risk the two measurements disagreeing about which
// commits belong to the cell.
func SplitTruthEntries(truth []TruthEntry, domain map[int64]bool) (own []TruthEntry, foreign int) {
	own = make([]TruthEntry, 0, len(truth))
	for _, e := range truth {
		if domain[e.Value] {
			own = append(own, e)
			continue
		}
		foreign++
	}
	return own, foreign
}

// Analyze compares the broker's event order against the database's commit
// order. truth is the value sequence in commit order (from the change stream,
// whose order is the oplog's); observed is the value sequence in broker order
// (Kafka offset order, or MQTT arrival order).
//
// Values encode which session wrote which write and are globally unique per
// run (see EncodeValue), so a value identifies exactly one commit. Where the
// broker repeats a value, the *first* arrival fixes its position: a later
// duplicate is a stale re-read, and letting it move the value would credit the
// publisher with an ordering it did not achieve.
func Analyze(truth, observed []int64) Defects {
	firstPos := make(map[int64]int, len(observed))
	observedCount := make(map[int64]int, len(observed))
	for i, v := range observed {
		if _, seen := firstPos[v]; !seen {
			firstPos[v] = i
		}
		observedCount[v]++
	}
	truthCount := make(map[int64]int, len(truth))
	for _, v := range truth {
		truthCount[v]++
	}

	d := Defects{TruthEvents: len(truth), ObservedEvents: len(observed)}
	for v, n := range truthCount {
		if excess := observedCount[v] - n; excess > 0 {
			d.Stale += excess
		} else {
			d.Lost += -excess
		}
	}
	for v, n := range observedCount {
		if _, committed := truthCount[v]; !committed {
			d.Unexpected += n
		}
	}

	// The commit order restricted to values the broker also carried, mapped to
	// their arrival positions. Counting the inversions of that position
	// sequence is exactly counting the comparable pairs the broker got wrong.
	positions := make([]int, 0, len(truth))
	seen := make(map[int64]bool, len(truth))
	for _, v := range truth {
		if seen[v] {
			continue
		}
		seen[v] = true
		if p, ok := firstPos[v]; ok {
			positions = append(positions, p)
		}
	}
	d.Matched = len(positions)
	d.ComparablePairs = d.Matched * (d.Matched - 1) / 2
	d.InvertedPairs = countInversions(positions, len(observed))
	if d.ComparablePairs > 0 {
		d.InversionRate = float64(d.InvertedPairs) / float64(d.ComparablePairs)
	}
	return d
}

// countInversions returns the number of index pairs i < j with xs[i] > xs[j].
// The values are distinct positions in [0, size), so a Fenwick tree over the
// position space counts them in O(n log n) — the quadratic definition would be
// the dominant cost of a run at evaluation scale.
func countInversions(xs []int, size int) int {
	if len(xs) < 2 {
		return 0
	}
	tree := make([]int, size+1)
	add := func(i int) {
		for i++; i <= size; i += i & -i {
			tree[i]++
		}
	}
	// countAtMost returns how many inserted positions are <= i.
	countAtMost := func(i int) int {
		sum := 0
		for i++; i > 0; i -= i & -i {
			sum += tree[i]
		}
		return sum
	}
	inversions := 0
	for n, x := range xs {
		// Everything already inserted sits earlier in commit order; those with
		// a *later* arrival position than x are the pairs the broker inverted.
		inversions += n - countAtMost(x)
		add(x)
	}
	return inversions
}
