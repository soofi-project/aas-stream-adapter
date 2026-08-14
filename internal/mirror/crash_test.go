package mirror

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// resumableSource backs a fixed, ordered change log. Start emits the items that
// lie strictly AFTER the given checkpoint: resuming "behind cp-k" yields the
// items recorded after the one whose checkpoint is cp-k. from == nil replays
// the whole log from the beginning (the test's stand-in for an empty store).
type resumableSource struct {
	log  []StreamItem
	from Checkpoint
}

func (s *resumableSource) Name() string { return "resumable" }

func (s *resumableSource) Start(ctx context.Context, from Checkpoint) (<-chan StreamItem, error) {
	s.from = from
	start := 0
	if from != nil {
		for i, it := range s.log {
			if bytes.Equal(it.Checkpoint, from) {
				start = i + 1
				break
			}
		}
	}
	ch := make(chan StreamItem, len(s.log))
	for _, it := range s.log[start:] {
		ch <- it
	}
	close(ch)
	return ch, nil
}

// crashStore is a stateful in-memory CheckpointStore. Load returns the last
// durably stored checkpoint. If failStoreAt is set (1-based), that Store call
// fails without persisting — simulating a crash after the event was published
// but before its checkpoint was written.
type crashStore struct {
	current     Checkpoint
	stored      []Checkpoint
	failStoreAt int
	storeCalls  int
}

var errStore = errors.New("store failed")

func (s *crashStore) Load(ctx context.Context) (Checkpoint, error) { return s.current, nil }

func (s *crashStore) Store(ctx context.Context, cp Checkpoint) error {
	s.storeCalls++
	if s.failStoreAt != 0 && s.storeCalls == s.failStoreAt {
		return errStore
	}
	s.current = cp
	s.stored = append(s.stored, cp)
	return nil
}

func (s *crashStore) Close() error { return nil }

func makeLog(names ...string) []StreamItem {
	log := make([]StreamItem, len(names))
	for i, n := range names {
		log[i] = StreamItem{Event: ev(n), Checkpoint: Checkpoint(checkpointFor(i + 1))}
	}
	return log
}

func checkpointFor(n int) string {
	return "cp-" + string(rune('0'+n))
}

// TestCrashAfterPublishBeforeStoreReplaysExactlyOnce reproduces the spec's
// crash scenario: the process crashes after Publish(3) but before Store(3).
// On restart the pipeline must replay event 3 exactly once and then continue
// at event 4.
func TestCrashAfterPublishBeforeStoreReplaysExactlyOnce(t *testing.T) {
	log := makeLog("EV1", "EV2", "EV3", "EV4", "EV5")
	store := &crashStore{failStoreAt: 3} // crash while storing the 3rd checkpoint

	// First run: publishes EV1..EV3, then the 3rd Store crashes.
	pub1 := &recordingPublisher{}
	src1 := &resumableSource{log: log}
	err := Run(context.Background(), src1, PassthroughRouter{}, pub1, store, nil)
	if !errors.Is(err, errStore) {
		t.Fatalf("first run error = %v, want errStore", err)
	}
	if got := changeTypes(pub1.published); !equalStrings(got, []string{"EV1", "EV2", "EV3"}) {
		t.Fatalf("first run published = %v, want [EV1 EV2 EV3]", got)
	}
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1", "cp-2"}) {
		t.Fatalf("checkpoint must not have advanced past cp-2, got %v", got)
	}

	// Restart: the store no longer fails; the source resumes behind cp-2.
	store.failStoreAt = 0
	pub2 := &recordingPublisher{}
	src2 := &resumableSource{log: log}
	if err := Run(context.Background(), src2, PassthroughRouter{}, pub2, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("second run error = %v, want ErrSourceTerminated", err)
	}

	// EV3 is replayed exactly once, then processing continues at EV4.
	if got := changeTypes(pub2.published); !equalStrings(got, []string{"EV3", "EV4", "EV5"}) {
		t.Fatalf("second run published = %v, want [EV3 EV4 EV5]", got)
	}
	if string(src2.from) != "cp-2" {
		t.Errorf("second run resumed from %q, want cp-2", string(src2.from))
	}
	// Across both runs EV3 was published exactly twice (one duplicate); every
	// other event exactly once.
	total := append(changeTypes(pub1.published), changeTypes(pub2.published)...)
	if got := count(total, "EV3"); got != 2 {
		t.Errorf("EV3 published %d times, want exactly 2 (one replay)", got)
	}
	for _, n := range []string{"EV1", "EV2", "EV4", "EV5"} {
		if got := count(total, n); got != 1 {
			t.Errorf("%s published %d times, want exactly 1", n, got)
		}
	}
	// Final checkpoint advanced to the end.
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1", "cp-2", "cp-3", "cp-4", "cp-5"}) {
		t.Errorf("final stored checkpoints = %v, want cp-1..cp-5", got)
	}
}

// TestPublishFailureLosesNothingAcrossRestart verifies that a failed publish
// leaves the checkpoint unchanged, so the event is re-delivered (not lost)
// after a restart.
func TestPublishFailureLosesNothingAcrossRestart(t *testing.T) {
	log := makeLog("EV1", "EV2", "EV3")
	store := &crashStore{}

	// First run: EV2's publish fails. EV1 is published+checkpointed; EV2 is not.
	pub1 := &recordingPublisher{failAt: 2}
	err := Run(context.Background(), &resumableSource{log: log}, PassthroughRouter{}, pub1, store, nil)
	if !errors.Is(err, errPublish) {
		t.Fatalf("first run error = %v, want errPublish", err)
	}
	if got := changeTypes(pub1.published); !equalStrings(got, []string{"EV1"}) {
		t.Fatalf("first run published = %v, want [EV1]", got)
	}
	if string(store.current) != "cp-1" {
		t.Fatalf("checkpoint = %q after publish failure, want cp-1 (unchanged)", string(store.current))
	}

	// Restart: EV2 is re-delivered (no loss), then EV3.
	pub2 := &recordingPublisher{}
	if err := Run(context.Background(), &resumableSource{log: log}, PassthroughRouter{}, pub2, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("second run error = %v, want ErrSourceTerminated", err)
	}
	if got := changeTypes(pub2.published); !equalStrings(got, []string{"EV2", "EV3"}) {
		t.Errorf("second run published = %v, want [EV2 EV3]", got)
	}
}

func count(xs []string, target string) int {
	n := 0
	for _, x := range xs {
		if x == target {
			n++
		}
	}
	return n
}
