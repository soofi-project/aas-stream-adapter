package ordering

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// kafkaRecorder reads one topic's partition 0 in offset order.
//
// Offset order within a partition is Kafka's only ordering guarantee, so the
// topic must have exactly one partition for "broker order" to mean anything at
// all. That is asserted rather than assumed — a topic silently created with
// more partitions would scatter the events and produce inversions that no
// publisher caused.
type kafkaRecorder struct {
	brokers string
	topic   string

	reader *kafka.Reader
	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex
	messages []RecordedMessage
	err      error
}

func newKafkaRecorder(brokers, topic string) *kafkaRecorder {
	return &kafkaRecorder{brokers: brokers, topic: topic}
}

func (k *kafkaRecorder) Topic() string { return k.topic }

func splitBrokers(brokers string) []string {
	parts := strings.Split(brokers, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Start creates the topic if it does not exist yet, verifies it has a single
// partition, and positions a reader at the live end.
func (k *kafkaRecorder) Start(ctx context.Context) error {
	end, err := k.ensureSinglePartitionTopic(ctx)
	if err != nil {
		return err
	}
	k.reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:   splitBrokers(k.brokers),
		Topic:     k.topic,
		Partition: 0,
		MinBytes:  1,
		MaxBytes:  1 << 20,
		MaxWait:   200 * time.Millisecond,
	})
	// Seek to an absolute offset read from the broker, not to
	// kafka.LastOffset. SetOffset on a fresh Reader is local bookkeeping: it
	// records the sentinel and resolves it inside the background loop on the
	// first ReadMessage, after a dial and a leader lookup. Anything published
	// in that window would be skipped — and since the two arms' recorders are
	// started one after the other, skipped asymmetrically. An absolute offset
	// resolved before Start returns closes the window: every later message
	// sits at or beyond it.
	//
	// Starting at the end rather than at 0 is deliberate: whatever is already
	// on the topic belongs to an earlier run.
	if err := k.reader.SetOffset(end); err != nil {
		_ = k.reader.Close()
		return fmt.Errorf("ordering: seek %s to offset %d: %w", k.topic, end, err)
	}

	readCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	k.cancel = cancel
	k.done = make(chan struct{})
	go k.consume(readCtx)
	return nil
}

// ensureSinglePartitionTopic creates the topic with one partition if it is
// missing, checks what actually exists, and returns the partition's current
// end offset.
func (k *kafkaRecorder) ensureSinglePartitionTopic(ctx context.Context) (int64, error) {
	conn, err := kafka.DialContext(ctx, "tcp", splitBrokers(k.brokers)[0])
	if err != nil {
		return 0, fmt.Errorf("ordering: dial kafka %s: %w", k.brokers, err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return 0, fmt.Errorf("ordering: kafka controller: %w", err)
	}
	admin, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return 0, fmt.Errorf("ordering: dial kafka controller: %w", err)
	}
	defer admin.Close()

	err = admin.CreateTopics(kafka.TopicConfig{Topic: k.topic, NumPartitions: 1, ReplicationFactor: 1})
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
		return 0, fmt.Errorf("ordering: create topic %s: %w", k.topic, err)
	}

	partitions, err := conn.ReadPartitions(k.topic)
	if err != nil {
		return 0, fmt.Errorf("ordering: read partitions of %s: %w", k.topic, err)
	}
	if len(partitions) != 1 {
		return 0, fmt.Errorf("ordering: topic %s has %d partitions — Kafka orders within a partition only, "+
			"so the ordering comparison needs exactly one", k.topic, len(partitions))
	}

	// The end offset must come from the partition *leader*; a non-leader
	// connection cannot answer it.
	leader := partitions[0].Leader
	leaderConn, err := kafka.DialLeader(ctx, "tcp", net.JoinHostPort(leader.Host, strconv.Itoa(leader.Port)), k.topic, 0)
	if err != nil {
		return 0, fmt.Errorf("ordering: dial leader of %s: %w", k.topic, err)
	}
	defer leaderConn.Close()
	end, err := leaderConn.ReadLastOffset()
	if err != nil {
		return 0, fmt.Errorf("ordering: read end offset of %s: %w", k.topic, err)
	}
	return end, nil
}

func (k *kafkaRecorder) consume(ctx context.Context) {
	defer close(k.done)
	for {
		msg, err := k.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				k.mu.Lock()
				if k.err == nil {
					k.err = fmt.Errorf("ordering: read %s: %w", k.topic, err)
				}
				k.mu.Unlock()
			}
			return
		}
		// The host clock, not msg.Time. Kafka's message timestamp is set by the
		// producer (or by the broker, depending on the topic's
		// message.timestamp.type) and so comes off a clock this process shares
		// with neither. The ground truth is stamped here too, and only two
		// stamps from the same clock subtract cleanly — see TruthEntry.
		at := time.Now()
		value := append([]byte(nil), msg.Value...)
		k.mu.Lock()
		k.messages = append(k.messages, RecordedMessage{Data: value, At: at})
		k.mu.Unlock()
	}
}

func (k *kafkaRecorder) Messages() []RecordedMessage {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]RecordedMessage(nil), k.messages...)
}

func (k *kafkaRecorder) Err() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.err
}

func (k *kafkaRecorder) Close() error {
	if k.cancel != nil {
		k.cancel()
		<-k.done
	}
	if k.reader != nil {
		return k.reader.Close()
	}
	return nil
}
