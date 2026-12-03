// Package nats implements mirror.SourceAdapter for consuming
// IDTAEventPayload messages from a NATS JetStream subject — the IN-mirror
// counterpart of the OUT publisher in internal/sink/nats.
//
// The consumer reads JSON-encoded IDTAEventPayload messages from a JetStream
// subject and emits them as IngestedEvent on the mirror pipeline. The NATS
// stream sequence number AFTER the message (sequence+1) is carried as
// StreamItem.Checkpoint (big-endian uint64), so the caller can persist it via
// mirror.CheckpointStore for at-least-once resume without replaying the
// checkpointed event itself.
//
// A new ephemeral consumer is created on each Start call, positioned at
// the checkpointed sequence or at the latest message (live tail) for a
// first-time start. The consumer is deleted before being recreated so the
// deliver policy is always applied fresh.
package nats

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/redact"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/wire"
)

// Config configures the NATS JetStream IN consumer.
type Config struct {
	// URL is the NATS server URL (e.g. "nats://localhost:4222"). Required.
	URL string
	// Subject is the JetStream subject to consume events from. Required.
	Subject string
	// Stream is the JetStream stream name. When empty it is derived from
	// Subject via DefaultStreamName.
	Stream string
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// DefaultStreamName derives a JetStream stream name from subject.
// It matches the naming convention in internal/sink/nats/publisher.go.
func DefaultStreamName(subject string) string {
	return strings.ToUpper(strings.NewReplacer(".", "-").Replace(subject))
}

// Consumer implements mirror.SourceAdapter by reading IDTAEventPayload
// messages from a NATS JetStream subject and emitting them as IngestedEvent.
type Consumer struct {
	nc  *nats.Conn
	js  jetstream.JetStream
	cfg Config
	log *slog.Logger

	// mu guards cancel, the internal cancellation of the currently running
	// pump goroutine (if any) — set by Start, called by both Close and the
	// pump's own ConsumeErrHandler so a fatal consume error or an explicit
	// Close reliably unblocks pump's select loop even if the ctx passed to
	// Start is never cancelled by the caller.
	mu     sync.Mutex
	cancel context.CancelFunc
}

// Compile-time assertion.
var _ mirror.SourceAdapter = (*Consumer)(nil)

// New validates cfg, connects to the NATS server, and returns a Consumer.
// The connection is established eagerly so misconfigured URLs surface at
// startup rather than on the first Start.
func New(cfg Config) (*Consumer, error) {
	if cfg.URL == "" {
		return nil, errors.New("nats consumer: Config.URL is required")
	}
	if cfg.Subject == "" {
		return nil, errors.New("nats consumer: Config.Subject is required")
	}
	stream := cfg.Stream
	if stream == "" {
		stream = DefaultStreamName(cfg.Subject)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	nc, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("nats consumer: connect to %q: %w", redact.URL(cfg.URL), err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("nats consumer: create jetstream context: %w", err)
	}

	return &Consumer{
		nc:  nc,
		js:  js,
		cfg: Config{URL: cfg.URL, Subject: cfg.Subject, Stream: stream, Logger: logger},
		log: logger,
	}, nil
}

// Name implements mirror.SourceAdapter.
func (c *Consumer) Name() string { return "nats-in:" + c.cfg.Subject }

// Start implements mirror.SourceAdapter.
//
// It ensures the JetStream stream exists, creates a fresh consumer
// positioned at the given checkpoint (big-endian uint64 stream sequence of
// the first message still to deliver), and emits one StreamItem per consumed
// message with the sequence AFTER it (sequence+1) as Checkpoint, so resuming
// at a stored checkpoint never replays the checkpointed event (the
// mirror.StreamItem contract). When from is nil the consumer starts at the latest message
// (live tail; no replay of pre-existing messages). The returned channel is
// closed when ctx is cancelled, Close is called, or the consumer encounters
// a fatal error (e.g. its JetStream consumer is deleted out from under it).
func (c *Consumer) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	stream, err := c.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     c.cfg.Stream,
		Subjects: []string{c.cfg.Subject},
	})
	if err != nil {
		return nil, fmt.Errorf("nats consumer: ensure stream %q: %w", c.cfg.Stream, err)
	}

	consumerName := consumerName(c.cfg.Subject)

	// Delete any stale consumer so the deliver policy is applied fresh.
	if err := c.js.DeleteConsumer(ctx, c.cfg.Stream, consumerName); err != nil {
		// Ignore "not found" — first start or already cleaned up.
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeConsumerNotFound {
			// expected on first start
		} else {
			c.log.Warn("nats consumer: delete stale consumer (ignored)",
				"error", err, "consumer", consumerName)
		}
	}

	cfg := jetstream.ConsumerConfig{
		Name:              consumerName,
		AckPolicy:         jetstream.AckExplicitPolicy,
		InactiveThreshold: 5 * time.Minute,
	}

	if len(from) > 0 {
		if len(from) != 8 {
			return nil, fmt.Errorf("nats consumer: invalid checkpoint length %d (want 8 bytes) on subject %q", len(from), c.cfg.Subject)
		}
		seq := binary.BigEndian.Uint64(from)
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = seq
	} else {
		cfg.DeliverPolicy = jetstream.DeliverNewPolicy
	}

	cons, err := stream.CreateConsumer(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("nats consumer: create consumer on stream %q: %w", c.cfg.Stream, err)
	}

	// pumpCtx is cancelled by both Close and pump's own ConsumeErrHandler (on
	// a fatal consume error), independently of ctx, so pump's select loop
	// always has a way to unblock even if the caller never cancels ctx.
	pumpCtx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()

	ch := make(chan mirror.StreamItem)
	go c.pump(pumpCtx, cancel, cons, ch)
	return ch, nil
}

// Close cancels the running pump (if any) and drains the NATS connection
// (disconnects gracefully).
func (c *Consumer) Close() error {
	c.mu.Lock()
	cancel := c.cancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return c.nc.Drain()
}

// pump runs the Consume callback loop, decoding each message and forwarding
// it as a StreamItem on ch.
func (c *Consumer) pump(ctx context.Context, cancel context.CancelFunc, cons jetstream.Consumer, ch chan<- mirror.StreamItem) {
	msgCh := make(chan jetstream.Msg, 256)

	cc, err := cons.Consume(func(msg jetstream.Msg) {
		select {
		case msgCh <- msg:
		case <-ctx.Done():
		}
	}, jetstream.ConsumeErrHandler(func(consumeCtx jetstream.ConsumeContext, err error) {
		c.log.Error("nats consumer: consume error", "error", err)
		if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrBadRequest) {
			// The underlying pull subscription has already stopped itself for
			// these errors (jetstream's handleStatusMsg calls Stop() right
			// after invoking this handler for exactly these two), so nothing
			// will ever feed msgCh again. Cancel so the select loop below
			// does not block forever on a dead subscription.
			cancel()
		}
	}))
	if err != nil {
		c.log.Error("nats consumer: start consume handler", "error", err)
		close(ch)
		return
	}

	defer close(ch)
	defer cc.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-msgCh:
			payload, err := decodeIDTAPayload(msg.Data())
			if err != nil {
				c.log.Error("nats consumer: decode payload, dropping message", "error", err)
				c.ack(msg) // deliberately dropped — do not let JetStream redeliver it
				continue
			}

			meta, err := msg.Metadata()
			if err != nil {
				c.log.Error("nats consumer: get metadata, dropping message", "error", err)
				c.ack(msg)
				continue
			}

			// Checkpoint is the sequence AFTER this message: resuming at a
			// stored checkpoint delivers the next unseen message, never a
			// replay of the checkpointed one.
			cp := make(mirror.Checkpoint, 8)
			binary.BigEndian.PutUint64(cp, meta.Sequence.Stream+1)

			item := mirror.StreamItem{
				Event:      &event.IngestedEvent{Payload: payload},
				Checkpoint: cp,
				// No CommitID: this is the inbound path, whose only consumer is
				// the REST Applier and which has no database commit behind the
				// change.
			}

			select {
			case ch <- item:
				// The consumer uses AckExplicitPolicy; without an ack JetStream
				// redelivers the message after AckWait forever. Handing the item
				// to the pipeline is enough for the ack — resume-after-crash is
				// the checkpoint store's job, not the ack floor's.
				c.ack(msg)
			case <-ctx.Done():
				return
			}
		}
	}
}

// ack acknowledges msg, logging (not failing) on error: a lost ack only means
// one redelivery after AckWait, which the idempotent apply path absorbs.
func (c *Consumer) ack(msg jetstream.Msg) {
	if err := msg.Ack(); err != nil {
		c.log.Warn("nats consumer: ack failed (message will be redelivered)", "error", err)
	}
}

// consumerName returns a fixed consumer name derived from the subject.
// The consumer is deleted and recreated on each Start, so the name is
// deterministic and does not accumulate stale consumers.
func consumerName(subject string) string {
	s := strings.NewReplacer(".", "-", "_", "-").Replace(subject)
	return "aas-in-" + s
}

// decodeIDTAPayload unmarshals JSON-encoded IDTAEventPayload bytes, accepting
// only the native json encoding (see wire.DecodeNativeJSON).
var decodeIDTAPayload = wire.DecodeNativeJSON
