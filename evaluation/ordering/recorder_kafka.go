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
	messages [][]byte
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
	if err := k.ensureSinglePartitionTopic(ctx); err != nil {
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
	// Start at the live end: anything already on the topic belongs to an
	// earlier run and would count as unexpected events in this one.
	if err := k.reader.SetOffset(kafka.LastOffset); err != nil {
		_ = k.reader.Close()
		return fmt.Errorf("ordering: seek %s to the live end: %w", k.topic, err)
	}

	readCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	k.cancel = cancel
	k.done = make(chan struct{})
	go k.consume(readCtx)
	return nil
}

// ensureSinglePartitionTopic creates the topic with one partition if it is
// missing, then checks what actually exists.
func (k *kafkaRecorder) ensureSinglePartitionTopic(ctx context.Context) error {
	conn, err := kafka.DialContext(ctx, "tcp", splitBrokers(k.brokers)[0])
	if err != nil {
		return fmt.Errorf("ordering: dial kafka %s: %w", k.brokers, err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("ordering: kafka controller: %w", err)
	}
	admin, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("ordering: dial kafka controller: %w", err)
	}
	defer admin.Close()

	err = admin.CreateTopics(kafka.TopicConfig{Topic: k.topic, NumPartitions: 1, ReplicationFactor: 1})
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
		return fmt.Errorf("ordering: create topic %s: %w", k.topic, err)
	}

	partitions, err := conn.ReadPartitions(k.topic)
	if err != nil {
		return fmt.Errorf("ordering: read partitions of %s: %w", k.topic, err)
	}
	if len(partitions) != 1 {
		return fmt.Errorf("ordering: topic %s has %d partitions — Kafka orders within a partition only, "+
			"so the ordering comparison needs exactly one", k.topic, len(partitions))
	}
	return nil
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
		value := append([]byte(nil), msg.Value...)
		k.mu.Lock()
		k.messages = append(k.messages, value)
		k.mu.Unlock()
	}
}

func (k *kafkaRecorder) Messages() [][]byte {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([][]byte(nil), k.messages...)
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
