package kafka

// This file implements mirror.CheckpointStore on top of a log-compacted Kafka
// topic — the Kafka counterpart to a NATS JetStream KV bucket.
//
// The checkpoint of every source is one record in a shared, single-partition
// topic, keyed by the source name. Log compaction keeps only the last value per
// key, so the topic stays small (≈ one record per source) no matter how often
// checkpoints are written. Load reads the whole partition once (offset 0 → high
// watermark) and keeps the last value seen for this store's source key.
//
// Compaction is a space optimisation, not a correctness requirement: Load
// always returns the last record for the key, whether or not the broker has
// compacted the older ones. A non-compacted topic therefore still yields the
// correct checkpoint; it just grows unbounded. Use CreateCheckpointTopic to
// provision the topic with cleanup.policy=compact for production.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// DefaultCheckpointTopic is the topic used when CheckpointConfig.Topic is empty.
const DefaultCheckpointTopic = "aas-stream-adapter.checkpoints"

// maxCheckpointBatchBytes bounds a single ReadBatch fetch. Checkpoint records
// are tiny (a resume token), so a few MiB comfortably covers a snapshot of the
// partition in one or two batches.
const maxCheckpointBatchBytes = 4 << 20 // 4 MiB

// recordReader reads the checkpoint partition from the start of the log up to
// the current high watermark and then stops, without blocking for future
// records. It is extracted so Load's "last value per key" logic is unit-testable
// with an in-memory double, exactly as messageWriter is for Publish.
type recordReader interface {
	readAll(ctx context.Context) ([]kafkago.Message, error)
	Close() error
}

// CheckpointConfig configures the Kafka checkpoint store.
type CheckpointConfig struct {
	// URL is a comma-separated list of broker addresses (host:port). Required.
	URL string
	// Topic is the compacted topic checkpoints are stored in. Empty means
	// DefaultCheckpointTopic.
	Topic string
	// Source is the key this store reads and writes — the SourceAdapter.Name()
	// of the source whose position is being checkpointed. Required.
	Source string
	// Acks selects the acknowledgment level for Store: "none", "one" or "all".
	// Defaults to "all" so a stored checkpoint is durable before Store returns.
	Acks string
	// MaxAttempts bounds automatic retries of a failed write. Defaults to
	// defaultMaxAttempts when <= 0.
	MaxAttempts int
	// Logger receives debug/warning output. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// CheckpointStore implements mirror.CheckpointStore against a compacted Kafka
// topic. Use NewCheckpointStore to construct one; Close releases the underlying
// reader and writer.
type CheckpointStore struct {
	source string
	topic  string
	url    string
	w      messageWriter
	r      recordReader
	log    *slog.Logger
}

// NewCheckpointStore validates cfg and returns a CheckpointStore backed by a
// kafka-go Writer (for Store) and a partition reader (for Load).
//
// kafka-go connects lazily, so NewCheckpointStore performs no network I/O; a
// broker outage only surfaces on the first Load or Store.
func NewCheckpointStore(cfg CheckpointConfig) (*CheckpointStore, error) {
	if cfg.URL == "" {
		return nil, errors.New("kafka: CheckpointConfig.URL is required")
	}
	if cfg.Source == "" {
		return nil, errors.New("kafka: CheckpointConfig.Source is required")
	}
	acks, err := requiredAcks(cfg.Acks)
	if err != nil {
		return nil, err
	}

	topic := cfg.Topic
	if topic == "" {
		topic = DefaultCheckpointTopic
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	brokers := splitBrokers(cfg.URL)

	w := &kafkago.Writer{
		Addr:  kafkago.TCP(brokers...),
		Topic: topic,
		// Pin every checkpoint to partition 0. Load reads partition 0 only, so
		// this keeps it correct even if the topic was created (or auto-created)
		// with more than one partition — otherwise a key-hashed write could land
		// on a partition Load never reads, silently losing the checkpoint.
		Balancer:     singlePartitionBalancer{},
		RequiredAcks: acks,
		MaxAttempts:  maxAttempts,
		// Store is called synchronously once per published event; with the
		// kafka-go defaults (BatchSize=100, BatchTimeout=1s) every checkpoint
		// would wait out the full batch timeout, adding ~1s per event on top
		// of the publisher's own write. BatchSize=1 sends immediately.
		BatchSize: 1,
		// Local/dev brokers (auto.create.topics.enable=true) get a default,
		// non-compacted topic on first write; production should pre-create it
		// compacted via CreateCheckpointTopic.
		AllowAutoTopicCreation: true,
	}

	return &CheckpointStore{
		source: cfg.Source,
		topic:  topic,
		url:    cfg.URL,
		w:      w,
		r:      &partitionReader{brokers: brokers, topic: topic},
		log:    logger,
	}, nil
}

// EnsureTopic provisions the checkpoint topic as a single-partition,
// log-compacted topic if it does not already exist. It is the optional
// provisioning hook the composition root calls best-effort at startup; the
// store works against a pre-existing or auto-created topic regardless.
//
// NewCheckpointStore stays lazy (no network I/O); provisioning happens only
// when EnsureTopic is called explicitly.
func (s *CheckpointStore) EnsureTopic(ctx context.Context) error {
	return CreateCheckpointTopic(ctx, CheckpointConfig{URL: s.url, Topic: s.topic})
}

// singlePartitionBalancer is a kafka-go Balancer that routes every message to
// partition 0, making the checkpoint topic effectively single-partition no
// matter how many partitions it actually has. This is the write-side guarantee
// that pairs with partitionReader reading partition 0.
type singlePartitionBalancer struct{}

func (singlePartitionBalancer) Balance(kafkago.Message, ...int) int { return 0 }

// Load reads the checkpoint partition and returns the last value stored under
// this store's source key, or nil if none has been stored yet (first start ⇒
// live tail) or the key's last record is a tombstone.
func (s *CheckpointStore) Load(ctx context.Context) (mirror.Checkpoint, error) {
	msgs, err := s.r.readAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("kafka: load checkpoints from topic %q: %w", s.topic, err)
	}

	var cp mirror.Checkpoint
	for _, m := range msgs {
		if string(m.Key) != s.source {
			continue
		}
		if m.Value == nil {
			cp = nil // tombstone: the key was deleted
			continue
		}
		// Copy: the reader may reuse or release the message buffer.
		cp = append(mirror.Checkpoint(nil), m.Value...)
	}

	s.log.Debug("checkpoint loaded", "source", s.source, "topic", s.topic, "found", cp != nil)
	return cp, nil
}

// Store writes cp to the topic keyed by the source name and returns only after
// the broker has acknowledged (per Acks). A non-nil error means the checkpoint
// was not durably stored; the caller must not treat the position as advanced.
func (s *CheckpointStore) Store(ctx context.Context, cp mirror.Checkpoint) error {
	msg := kafkago.Message{Key: []byte(s.source), Value: cp}
	if err := s.w.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka: store checkpoint for %q in topic %q: %w", s.source, s.topic, err)
	}
	return nil
}

// Close releases the underlying writer and reader.
func (s *CheckpointStore) Close() error {
	return errors.Join(s.w.Close(), s.r.Close())
}

// partitionReader reads partition 0 of a topic from the first offset to the high
// watermark in one snapshot, used by Load. It is the real broker counterpart of
// recordReader; the snapshot logic here is exercised by the integration
// tests, while Load's per-key selection is covered by the unit tests.
type partitionReader struct {
	brokers []string
	topic   string
}

func (pr *partitionReader) readAll(ctx context.Context) ([]kafkago.Message, error) {
	conn, err := dialAny(pr.brokers, func(addr string) (*kafkago.Conn, error) {
		return kafkago.DialLeader(ctx, "tcp", addr, pr.topic, 0)
	})
	if err != nil {
		return nil, fmt.Errorf("dial leader: %w", err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, fmt.Errorf("set read deadline: %w", err)
		}
	}

	first, last, err := conn.ReadOffsets()
	if err != nil {
		return nil, fmt.Errorf("read offsets: %w", err)
	}
	if first >= last {
		return nil, nil // empty partition
	}
	if _, err := conn.Seek(first, kafkago.SeekAbsolute); err != nil {
		return nil, fmt.Errorf("seek to %d: %w", first, err)
	}

	var msgs []kafkago.Message
	for len(msgs) == 0 || msgs[len(msgs)-1].Offset < last-1 {
		before := len(msgs)
		batch := conn.ReadBatch(1, maxCheckpointBatchBytes)
		for {
			m, err := batch.ReadMessage()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = batch.Close()
				return nil, fmt.Errorf("read message: %w", err)
			}
			msgs = append(msgs, m)
			if m.Offset >= last-1 {
				break
			}
		}
		if err := batch.Close(); err != nil {
			return nil, fmt.Errorf("close batch: %w", err)
		}
		if len(msgs) == before {
			// No progress although the high watermark is not yet reached:
			// bail out rather than spin forever on a stuck partition.
			return nil, fmt.Errorf("checkpoint read stalled at offset %d before high watermark %d", first, last)
		}
	}
	return msgs, nil
}

// Close is a no-op: partitionReader dials a fresh connection per readAll and
// closes it there, holding no long-lived resources.
func (pr *partitionReader) Close() error { return nil }

// dialAny dials each broker in turn and returns the first connection that
// succeeds, so the bootstrap dial does not hinge on brokers[0] being reachable.
// If every broker fails it returns the joined errors. brokers is always
// non-empty: both NewCheckpointStore and CreateCheckpointTopic require a URL.
func dialAny(brokers []string, dial func(addr string) (*kafkago.Conn, error)) (*kafkago.Conn, error) {
	var errs []error
	for _, b := range brokers {
		c, err := dial(b)
		if err == nil {
			return c, nil
		}
		errs = append(errs, err)
	}
	return nil, errors.Join(errs...)
}

// CreateCheckpointTopic provisions the checkpoint topic as a single-partition,
// log-compacted topic (cleanup.policy=compact). It is idempotent: if the topic
// already exists it has no effect. Call it once at deploy time so production
// brokers keep the topic compacted instead of relying on a broker's default,
// non-compacted auto-creation.
func CreateCheckpointTopic(ctx context.Context, cfg CheckpointConfig) error {
	if cfg.URL == "" {
		return errors.New("kafka: CheckpointConfig.URL is required")
	}
	topic := cfg.Topic
	if topic == "" {
		topic = DefaultCheckpointTopic
	}
	brokers := splitBrokers(cfg.URL)

	conn, err := dialAny(brokers, func(addr string) (*kafkago.Conn, error) {
		return kafkago.DialContext(ctx, "tcp", addr)
	})
	if err != nil {
		return fmt.Errorf("kafka: dial broker: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("kafka: find controller: %w", err)
	}
	cc, err := kafkago.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("kafka: dial controller: %w", err)
	}
	defer cc.Close()

	err = cc.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
		ConfigEntries: []kafkago.ConfigEntry{
			{ConfigName: "cleanup.policy", ConfigValue: "compact"},
		},
	})
	if err != nil {
		return fmt.Errorf("kafka: create checkpoint topic %q: %w", topic, err)
	}
	// Wait for the leader, else the first Store can fail (see awaitLeader).
	if err := awaitLeader(ctx, brokers, topic); err != nil {
		return fmt.Errorf("kafka: checkpoint topic %q has no leader: %w", topic, err)
	}
	return nil
}

// Compile-time assertions.
var (
	_ mirror.CheckpointStore = (*CheckpointStore)(nil)
	_ kafkago.Balancer       = singlePartitionBalancer{}
)
