package nats

// CheckpointStore implements mirror.CheckpointStore against a NATS JetStream
// Key-Value bucket. One bucket is shared across sources; each source is a
// distinct key. History: 1 keeps only the latest value per key, mirroring the
// Kafka compacted-topic approach.
//
// The KV bucket is created or opened lazily on the first Load, Store, or
// EnsureTopic call via getOrCreateKV. NewCheckpointStore establishes the NATS
// connection eagerly so URL misconfiguration surfaces at startup.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/redact"
)

// DefaultCheckpointBucket is the KV bucket name used when CheckpointConfig.Bucket is empty.
//
// NATS KV bucket names may not contain '.', so this uses dashes where the Kafka
// counterpart (DefaultCheckpointTopic) uses dots — the names are intentionally
// not identical across brokers.
const DefaultCheckpointBucket = "aas-stream-adapter-checkpoints"

// defaultBucket returns cfg when non-empty, otherwise DefaultCheckpointBucket.
// Extracted so the defaulting is unit-testable without a real NATS connection
// (nats.Connect dials eagerly, so NewCheckpointStore cannot be used for this).
func defaultBucket(cfg string) string {
	if cfg == "" {
		return DefaultCheckpointBucket
	}
	return cfg
}

// kvStore is the subset of jetstream.KeyValue the store needs, extracted so
// Load and Store are unit-testable with an in-memory fake without a real broker.
type kvStore interface {
	Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error)
	Put(ctx context.Context, key string, value []byte) (uint64, error)
}

// CheckpointConfig configures the NATS JetStream KV checkpoint store.
type CheckpointConfig struct {
	// URL is the NATS server URL (e.g. "nats://localhost:4222"). Required.
	URL string
	// Bucket is the JetStream KV bucket checkpoints are stored in. Empty means
	// DefaultCheckpointBucket.
	Bucket string
	// Source is the key this store reads and writes — the SourceAdapter.Name()
	// of the source whose position is being checkpointed. Required.
	Source string
	// Logger receives debug/warning output. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// CheckpointStore implements mirror.CheckpointStore against a NATS JetStream KV
// bucket. Use NewCheckpointStore to construct one; Close drains and disconnects
// the underlying connection.
type CheckpointStore struct {
	nc     *nats.Conn
	js     jetstream.JetStream
	bucket string
	source string
	log    *slog.Logger

	// kvMu guards kv, which Load, Store, and EnsureTopic all lazily
	// initialize via getOrCreateKV; without it, concurrent callers race on
	// the unsynchronized field.
	kvMu sync.Mutex
	kv   kvStore
}

// NewCheckpointStore validates cfg, connects to the NATS server, and returns a
// CheckpointStore. The KV bucket is not opened here — it is created or opened
// lazily on the first Load, Store, or EnsureTopic call.
func NewCheckpointStore(cfg CheckpointConfig) (*CheckpointStore, error) {
	if cfg.URL == "" {
		return nil, errors.New("nats: CheckpointConfig.URL is required")
	}
	if cfg.Source == "" {
		return nil, errors.New("nats: CheckpointConfig.Source is required")
	}
	bucket := defaultBucket(cfg.Bucket)
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	nc, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("nats: connect to %q: %w", redact.URL(cfg.URL), err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("nats: create jetstream context: %w", err)
	}

	return &CheckpointStore{
		nc:     nc,
		js:     js,
		bucket: bucket,
		source: cfg.Source,
		log:    logger,
	}, nil
}

// getOrCreateKV returns the cached kvStore, creating the KV bucket if needed.
// CreateOrUpdateKeyValue is idempotent: calling it on an existing bucket with
// the same configuration is safe and simply returns the existing handle.
func (s *CheckpointStore) getOrCreateKV(ctx context.Context) (kvStore, error) {
	s.kvMu.Lock()
	defer s.kvMu.Unlock()
	if s.kv != nil {
		return s.kv, nil
	}
	kv, err := s.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  s.bucket,
		History: 1,
	})
	if err != nil {
		return nil, fmt.Errorf("nats: open or create KV bucket %q: %w", s.bucket, err)
	}
	s.kv = kv
	return kv, nil
}

// Load returns the last checkpoint stored for this source, or nil if none has
// been stored yet (first start → live tail).
func (s *CheckpointStore) Load(ctx context.Context) (mirror.Checkpoint, error) {
	kv, err := s.getOrCreateKV(ctx)
	if err != nil {
		return nil, err
	}
	entry, err := kv.Get(ctx, s.source)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		s.log.Debug("no checkpoint found", "source", s.source, "bucket", s.bucket)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("nats: load checkpoint for %q from bucket %q: %w", s.source, s.bucket, err)
	}
	cp := append(mirror.Checkpoint(nil), entry.Value()...)
	s.log.Debug("checkpoint loaded", "source", s.source, "bucket", s.bucket)
	return cp, nil
}

// Store writes cp to the KV bucket keyed by the source name and returns only
// after the JetStream server has acknowledged.
func (s *CheckpointStore) Store(ctx context.Context, cp mirror.Checkpoint) error {
	kv, err := s.getOrCreateKV(ctx)
	if err != nil {
		return err
	}
	if _, err := kv.Put(ctx, s.source, cp); err != nil {
		return fmt.Errorf("nats: store checkpoint for %q in bucket %q: %w", s.source, s.bucket, err)
	}
	return nil
}

// EnsureTopic implements checkpointProvisioner. It creates or updates the KV
// bucket so that the bucket exists with the correct configuration before the
// pipeline starts. Idempotent: safe to call repeatedly.
func (s *CheckpointStore) EnsureTopic(ctx context.Context) error {
	_, err := s.getOrCreateKV(ctx)
	return err
}

// Close drains the NATS connection (flushes pending frames before
// disconnecting) and releases all resources.
func (s *CheckpointStore) Close() error {
	return s.nc.Drain()
}

// Compile-time assertion.
var _ mirror.CheckpointStore = (*CheckpointStore)(nil)
