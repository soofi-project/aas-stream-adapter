package nats

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeKVStore implements kvStore for unit tests without a real broker.
type fakeKVStore struct {
	entries map[string][]byte
	getErr  error
	putErr  error
	putKey  string
	putVal  []byte
}

func (f *fakeKVStore) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	v, ok := f.entries[key]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return &fakeKVEntry{val: v}, nil
}

func (f *fakeKVStore) Put(_ context.Context, key string, value []byte) (uint64, error) {
	if f.putErr != nil {
		return 0, f.putErr
	}
	f.putKey = key
	f.putVal = append([]byte(nil), value...)
	if f.entries == nil {
		f.entries = make(map[string][]byte)
	}
	f.entries[key] = f.putVal
	return 1, nil
}

// fakeKVEntry implements jetstream.KeyValueEntry for unit tests.
type fakeKVEntry struct{ val []byte }

func (e *fakeKVEntry) Value() []byte                   { return e.val }
func (e *fakeKVEntry) Bucket() string                  { return "fake" }
func (e *fakeKVEntry) Key() string                     { return "" }
func (e *fakeKVEntry) Revision() uint64                { return 0 }
func (e *fakeKVEntry) Created() time.Time              { return time.Time{} }
func (e *fakeKVEntry) Delta() uint64                   { return 0 }
func (e *fakeKVEntry) Operation() jetstream.KeyValueOp { return jetstream.KeyValuePut }

const testSource = "mongodb-aas"

func testStore(kv kvStore) *CheckpointStore {
	return &CheckpointStore{
		kv:     kv,
		bucket: DefaultCheckpointBucket,
		source: testSource,
		log:    slog.Default(),
	}
}

// On first start the bucket has no entry for this source; Load returns nil.
func TestLoadReturnsNilOnFirstStart(t *testing.T) {
	s := testStore(&fakeKVStore{})
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil for a missing key", cp)
	}
}

// Entries for other sources share the bucket but must not be returned.
func TestLoadIgnoresOtherSources(t *testing.T) {
	kv := &fakeKVStore{entries: map[string][]byte{
		"postgres-submodel":          []byte("lsn-1"),
		"mongodb-conceptdescription": []byte("token-x"),
	}}
	s := testStore(kv)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil when no entry matches this source", cp)
	}
}

// KV history=1 keeps only the latest value; Load must return that value.
func TestLoadReturnsLastStoredValue(t *testing.T) {
	want := []byte("resume-token-99")
	kv := &fakeKVStore{entries: map[string][]byte{testSource: want}}
	s := testStore(kv)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(cp) != string(want) {
		t.Errorf("Load = %q, want %q", cp, want)
	}
}

// The returned checkpoint must not alias the KV entry's buffer.
func TestLoadCopiesValue(t *testing.T) {
	buf := []byte("token-1")
	kv := &fakeKVStore{entries: map[string][]byte{testSource: buf}}
	s := testStore(kv)
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// Mutate the original buffer; the loaded checkpoint must be unaffected.
	for i := range buf {
		buf[i] = 'X'
	}
	if string(cp) != "token-1" {
		t.Errorf("Load result changed when the source buffer was mutated: got %q", cp)
	}
}

func TestLoadPropagatesGetError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	s := testStore(&fakeKVStore{getErr: wantErr})
	if _, err := s.Load(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Load error = %v, want it to wrap %v", err, wantErr)
	}
}

// Store must use the source name as the KV key.
func TestStoreKeysWithSourceName(t *testing.T) {
	kv := &fakeKVStore{}
	s := testStore(kv)
	if err := s.Store(context.Background(), mirror.Checkpoint("token-9")); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if kv.putKey != testSource {
		t.Errorf("Put key = %q, want source name %q", kv.putKey, testSource)
	}
	if string(kv.putVal) != "token-9" {
		t.Errorf("Put value = %q, want checkpoint bytes %q", kv.putVal, "token-9")
	}
}

func TestStorePropagatesPutError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	s := testStore(&fakeKVStore{putErr: wantErr})
	if err := s.Store(context.Background(), mirror.Checkpoint("token")); !errors.Is(err, wantErr) {
		t.Fatalf("Store error = %v, want it to wrap %v", err, wantErr)
	}
}

func TestNewCheckpointStoreRequiresURLAndSource(t *testing.T) {
	if _, err := NewCheckpointStore(CheckpointConfig{Source: "s"}); err == nil {
		t.Error("expected error when URL is empty")
	}
	if _, err := NewCheckpointStore(CheckpointConfig{URL: "nats://localhost:4222"}); err == nil {
		t.Error("expected error when Source is empty")
	}
}

func TestNewCheckpointStoreDefaultsBucketName(t *testing.T) {
	// defaultBucket is what NewCheckpointStore calls to default an empty Bucket;
	// it is extracted because nats.Connect dials eagerly, so constructing a real
	// store in a unit test is not viable (cf. the Kafka counterpart, which can).
	if got := defaultBucket(""); got != DefaultCheckpointBucket {
		t.Errorf("defaultBucket(\"\") = %q, want %q", got, DefaultCheckpointBucket)
	}
	if got := defaultBucket("custom"); got != "custom" {
		t.Errorf("defaultBucket(\"custom\") = %q, want %q", got, "custom")
	}
}
