package kafka

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeRecordReader returns a primed snapshot of the checkpoint partition (or an
// error), so Load's "last value per key" logic is testable without a broker.
type fakeRecordReader struct {
	msgs   []kafkago.Message
	err    error
	closed bool
}

func (f *fakeRecordReader) readAll(context.Context) ([]kafkago.Message, error) {
	return f.msgs, f.err
}

func (f *fakeRecordReader) Close() error {
	f.closed = true
	return nil
}

const testSource = "mongodb-aas"

func testCheckpointStore(w messageWriter, r recordReader) *CheckpointStore {
	return &CheckpointStore{
		source: testSource,
		topic:  "aas-stream-adapter.checkpoints",
		w:      w,
		r:      r,
		log:    slog.Default(),
	}
}

func msg(key, value string) kafkago.Message {
	return kafkago.Message{Key: []byte(key), Value: []byte(value)}
}

// An empty partition (first start) means no checkpoint has been stored yet, so
// Load returns nil → the pipeline starts at the live tail.
func TestLoadReturnsNilWhenEmpty(t *testing.T) {
	s := testCheckpointStore(&fakeWriter{}, &fakeRecordReader{})
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil for an empty partition", cp)
	}
}

// Checkpoints for other sources share the topic but must not be returned.
func TestLoadIgnoresOtherSources(t *testing.T) {
	r := &fakeRecordReader{msgs: []kafkago.Message{
		msg("postgres-submodel", "lsn-1"),
		msg("mongodb-conceptdescription", "token-x"),
	}}
	s := testCheckpointStore(&fakeWriter{}, r)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil when no record matches this source", cp)
	}
}

// Compaction keeps every key's last value; Load must return the last value
// written for this source, ignoring earlier ones and interleaved other keys.
func TestLoadReturnsLastValueForSource(t *testing.T) {
	r := &fakeRecordReader{msgs: []kafkago.Message{
		msg(testSource, "token-1"),
		msg("other", "noise"),
		msg(testSource, "token-2"),
		msg("other", "noise-2"),
		msg(testSource, "token-3"),
	}}
	s := testCheckpointStore(&fakeWriter{}, r)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(cp) != "token-3" {
		t.Errorf("Load = %q, want the last value %q", cp, "token-3")
	}
}

// A tombstone (nil value) is how a compacted topic deletes a key; the last
// record for the source winning means a tombstone resets Load back to nil.
func TestLoadTreatsTombstoneAsAbsent(t *testing.T) {
	r := &fakeRecordReader{msgs: []kafkago.Message{
		msg(testSource, "token-1"),
		{Key: []byte(testSource), Value: nil},
	}}
	s := testCheckpointStore(&fakeWriter{}, r)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil after a tombstone", cp)
	}
}

// The returned checkpoint must not alias the reader's message buffer, which the
// reader may reuse or release.
func TestLoadCopiesValue(t *testing.T) {
	m := msg(testSource, "token-1")
	r := &fakeRecordReader{msgs: []kafkago.Message{m}}
	s := testCheckpointStore(&fakeWriter{}, r)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for i := range m.Value {
		m.Value[i] = 'X'
	}
	if string(cp) != "token-1" {
		t.Errorf("Load result changed when the source buffer was mutated: got %q", cp)
	}
}

func TestLoadReturnsReaderError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	s := testCheckpointStore(&fakeWriter{}, &fakeRecordReader{err: wantErr})
	if _, err := s.Load(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Load error = %v, want it to wrap %v", err, wantErr)
	}
}

// Store writes the checkpoint keyed by the source name, so compaction keeps one
// value per source.
func TestStoreWritesSourceKeyedMessage(t *testing.T) {
	w := &fakeWriter{}
	s := testCheckpointStore(w, &fakeRecordReader{})
	if err := s.Store(context.Background(), mirror.Checkpoint("token-9")); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if len(w.msgs) != 1 {
		t.Fatalf("expected 1 written message, got %d", len(w.msgs))
	}
	if got := string(w.msgs[0].Key); got != testSource {
		t.Errorf("message key = %q, want source name %q", got, testSource)
	}
	if got := string(w.msgs[0].Value); got != "token-9" {
		t.Errorf("message value = %q, want the checkpoint bytes", got)
	}
}

func TestStoreReturnsWriterError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	s := testCheckpointStore(&fakeWriter{err: wantErr}, &fakeRecordReader{})
	err := s.Store(context.Background(), mirror.Checkpoint("token"))
	if !errors.Is(err, wantErr) {
		t.Fatalf("Store error = %v, want it to wrap %v", err, wantErr)
	}
}

func TestCloseClosesWriterAndReader(t *testing.T) {
	w := &fakeWriter{}
	r := &fakeRecordReader{}
	s := testCheckpointStore(w, r)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !w.closed {
		t.Error("Close did not close the writer")
	}
	if !r.closed {
		t.Error("Close did not close the reader")
	}
}

func TestNewCheckpointStoreRequiresURLAndSource(t *testing.T) {
	if _, err := NewCheckpointStore(CheckpointConfig{Source: "s"}); err == nil {
		t.Error("expected error when URL is empty")
	}
	if _, err := NewCheckpointStore(CheckpointConfig{URL: "localhost:9092"}); err == nil {
		t.Error("expected error when Source is empty")
	}
}

func TestNewCheckpointStoreDefaultsTopic(t *testing.T) {
	s, err := NewCheckpointStore(CheckpointConfig{URL: "localhost:9092", Source: testSource})
	if err != nil {
		t.Fatalf("NewCheckpointStore: %v", err)
	}
	defer s.Close()
	if s.topic != DefaultCheckpointTopic {
		t.Errorf("topic = %q, want default %q", s.topic, DefaultCheckpointTopic)
	}
}

// Load reads partition 0 only, so every write must be pinned to partition 0
// regardless of how many partitions the topic has — otherwise a key-hashed
// write could land where Load never reads.
func TestSinglePartitionBalancerAlwaysReturnsZero(t *testing.T) {
	b := singlePartitionBalancer{}
	for _, partitions := range [][]int{{0}, {0, 1, 2}, {3, 7, 0, 11}} {
		if got := b.Balance(msg(testSource, "v"), partitions...); got != 0 {
			t.Errorf("Balance(%v) = %d, want 0", partitions, got)
		}
	}
}

// dialAny tries each broker in turn so the bootstrap dial does not hinge on
// brokers[0]: it returns the first connection that succeeds.
func TestDialAnyReturnsFirstSuccess(t *testing.T) {
	var tried []string
	want := &kafkago.Conn{}
	got, err := dialAny([]string{"a:9092", "b:9092", "c:9092"}, func(addr string) (*kafkago.Conn, error) {
		tried = append(tried, addr)
		if addr == "b:9092" {
			return want, nil
		}
		return nil, errors.New("refused")
	})
	if err != nil {
		t.Fatalf("dialAny: %v", err)
	}
	if got != want {
		t.Errorf("dialAny returned %p, want the successful conn %p", got, want)
	}
	// Must have stopped at the first success, not dialed c.
	if len(tried) != 2 || tried[0] != "a:9092" || tried[1] != "b:9092" {
		t.Errorf("dialAny tried %v, want [a:9092 b:9092] then stop", tried)
	}
}

// When every broker fails, dialAny returns the joined errors so the caller sees
// why each address was unreachable.
func TestDialAnyJoinsAllErrors(t *testing.T) {
	errA := errors.New("a down")
	errB := errors.New("b down")
	errs := map[string]error{"a:9092": errA, "b:9092": errB}
	got, err := dialAny([]string{"a:9092", "b:9092"}, func(addr string) (*kafkago.Conn, error) {
		return nil, errs[addr]
	})
	if got != nil {
		t.Errorf("dialAny returned a conn %p on all-fail, want nil", got)
	}
	if !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Fatalf("dialAny error = %v, want it to join both %v and %v", err, errA, errB)
	}
}

func TestNewCheckpointStoreRejectsInvalidAcks(t *testing.T) {
	_, err := NewCheckpointStore(CheckpointConfig{URL: "localhost:9092", Source: testSource, Acks: "sometimes"})
	if err == nil || !strings.Contains(err.Error(), "acks") {
		t.Fatalf("expected invalid-acks error, got %v", err)
	}
}
