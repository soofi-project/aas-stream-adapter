//go:build integration

package itest

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// Eventually polls fn until it returns nil or timeout elapses, failing the test
// with the last error on timeout. It is the integration-test stand-in for a
// fixed sleep: broker readiness and MongoDB change-stream propagation are racy,
// so callers retry (re-insert, re-read) rather than guess a delay.
func Eventually(t *testing.T, timeout time.Duration, fn func() error) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var err error
	for {
		if err = fn(); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("itest: condition not met within %s: %v", timeout, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// CreateTopic creates topic with the given partition count (replication factor
// 1) on the cluster's controller. An already-existing topic is treated as
// success, so it is safe to call once per test. Pre-creating the event topic
// keeps the publisher and the consumer agreed on the partition count instead of
// relying on broker auto-creation.
//
// After the controller acknowledges creation it polls the broker's topic
// metadata until the new topic is cluster-visible before returning. The
// publisher (a separate connection with its own metadata cache) can otherwise
// hit a stale-metadata race right after CreateTopics returns — failing the
// first produce with "Unknown Topic Or Partition" and killing the pipeline —
// which deterministically bites the 2nd/3rd topic a suite creates.
func CreateTopic(t *testing.T, brokers, topic string, partitions int) {
	t.Helper()

	conn, err := kafkago.Dial("tcp", firstBroker(brokers))
	if err != nil {
		t.Fatalf("itest: dial broker: %v", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		t.Fatalf("itest: find controller: %v", err)
	}
	cc, err := kafkago.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		t.Fatalf("itest: dial controller: %v", err)
	}
	defer cc.Close()

	if err := cc.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	}); err != nil && !topicExists(readPartitions(t, cc, ""), topic) {
		t.Fatalf("itest: create topic %q: %v", topic, err)
	}

	// Wait until the new topic is cluster-visible via a fresh metadata read.
	// Without this the next producer's cached metadata may not list the topic
	// yet, surfacing as "Unknown Topic Or Partition" on first publish.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if topicExists(readPartitions(t, conn, topic), topic) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("itest: topic %q not visible in broker metadata within timeout", topic)
}

// readPartitions returns the partitions the broker reports for topic (all
// topics when topic is ""), failing the test on a metadata error.
//
// kafka-go's Conn.ReadPartitions only takes the all-topics path when its
// variadic argument list has zero elements; passing "" through directly
// would query for a topic literally named "" instead.
func readPartitions(t *testing.T, c *kafkago.Conn, topic string) []kafkago.Partition {
	t.Helper()
	var (
		parts []kafkago.Partition
		err   error
	)
	if topic == "" {
		parts, err = c.ReadPartitions()
	} else {
		parts, err = c.ReadPartitions(topic)
	}
	if err != nil {
		// A transient metadata error is treated as "not visible yet"; the
		// caller's poll loop will retry.
		return nil
	}
	return parts
}

// topicExists reports whether any partition belongs to topic.
func topicExists(parts []kafkago.Partition, topic string) bool {
	for _, p := range parts {
		if p.Topic == topic {
			return true
		}
	}
	return false
}

// newReader builds a fresh partition-0 reader (no consumer group) that starts
// at the first offset, so every reader re-reads the whole partition from the
// beginning. Callers Close it.
func newReader(brokers, topic string) *kafkago.Reader {
	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:   splitBrokers(brokers),
		Topic:     topic,
		Partition: 0,
		MaxWait:   200 * time.Millisecond,
	})
}

// TryReadOneKafkaMessage reads the first message of topic's partition 0 within
// timeout. Unlike the assertion helpers it returns the error instead of failing
// the test, so it can drive an Eventually loop (e.g. retrying a write until the
// MongoDB change stream is live and the first event shows up).
func TryReadOneKafkaMessage(brokers, topic string, timeout time.Duration) (kafkago.Message, error) {
	r := newReader(brokers, topic)
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.ReadMessage(ctx)
}

// FindKafkaMessageByKey scans topic's partition 0 from the first offset and
// returns the first message whose key equals key, or fails the test after
// timeout. Used to pick the event for a specific entity out of the stream
// (publisher keys messages by the changed entity's id).
func FindKafkaMessageByKey(t *testing.T, brokers, topic, key string, timeout time.Duration) kafkago.Message {
	t.Helper()

	r := newReader(brokers, topic)
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("itest: no message with key %q on %q within %s: %v", key, topic, timeout, err)
		}
		if string(msg.Key) == key {
			return msg
		}
	}
}

// AwaitKafkaLeader waits until topic's partition 0 has a leader that answers
// an offset request, or fails the test after timeout. A broker that was just
// resumed or restarted answers "Not Leader For Partition" for a short while.
func AwaitKafkaLeader(t *testing.T, brokers, topic string, timeout time.Duration) {
	t.Helper()
	Eventually(t, timeout, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := kafkago.DialLeader(ctx, "tcp", firstBroker(brokers), topic, 0)
		if err != nil {
			return err
		}
		defer conn.Close()
		_, _, err = conn.ReadOffsets()
		return err
	})
}

// ReadKafkaTopic returns every message on topic's partition 0 up to the
// high-water mark read at the call. Unlike DrainKafkaMessages it does not
// take a quiet interval for the end, and every error, a missing topic
// included, fails the test: an empty result means the partition is empty,
// so a test may use it to assert absence.
func ReadKafkaTopic(t *testing.T, brokers, topic string, timeout time.Duration) []kafkago.Message {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := kafkago.DialLeader(ctx, "tcp", firstBroker(brokers), topic, 0)
	if err != nil {
		t.Fatalf("itest: dial leader of %q: %v", topic, err)
	}
	first, last, err := conn.ReadOffsets()
	_ = conn.Close()
	if err != nil {
		t.Fatalf("itest: offsets of %q: %v", topic, err)
	}
	if last <= first {
		return nil
	}

	r := newReader(brokers, topic)
	defer r.Close()
	msgs := make([]kafkago.Message, 0, last-first)
	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("itest: read %q up to offset %d (have %d messages): %v", topic, last, len(msgs), err)
		}
		msgs = append(msgs, msg)
		if msg.Offset >= last-1 {
			return msgs
		}
	}
}

// DrainKafkaMessages reads every message currently on topic's partition 0,
// returning once no further message arrives within settle. It is used to count
// what was delivered (e.g. to prove a restart did not mass-replay the log).
func DrainKafkaMessages(t *testing.T, brokers, topic string, settle time.Duration) []kafkago.Message {
	t.Helper()

	r := newReader(brokers, topic)
	defer r.Close()

	var msgs []kafkago.Message
	for {
		ctx, cancel := context.WithTimeout(context.Background(), settle)
		msg, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			// Deadline reached with nothing new: the partition is drained.
			return msgs
		}
		msgs = append(msgs, msg)
	}
}

// TopicCleanupPolicy returns the cleanup.policy of topic as reported by the
// broker, used to assert a checkpoint topic was provisioned compacted.
func TopicCleanupPolicy(t *testing.T, brokers, topic string) string {
	t.Helper()

	client := &kafkago.Client{Addr: kafkago.TCP(splitBrokers(brokers)...)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.DescribeConfigs(ctx, &kafkago.DescribeConfigsRequest{
		Resources: []kafkago.DescribeConfigRequestResource{{
			ResourceType: kafkago.ResourceTypeTopic,
			ResourceName: topic,
			ConfigNames:  []string{"cleanup.policy"},
		}},
	})
	if err != nil {
		t.Fatalf("itest: describe configs for %q: %v", topic, err)
	}
	for _, res := range resp.Resources {
		if res.Error != nil {
			t.Fatalf("itest: describe configs resource error for %q: %v", topic, res.Error)
		}
		for _, e := range res.ConfigEntries {
			if e.ConfigName == "cleanup.policy" {
				return e.ConfigValue
			}
		}
	}
	t.Fatalf("itest: cleanup.policy not reported for topic %q", topic)
	return ""
}

// splitBrokers splits a comma-separated broker list into trimmed, non-empty
// addresses (the kafka-go Reader/Client want a slice).
func splitBrokers(brokers string) []string {
	parts := strings.Split(brokers, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if b := strings.TrimSpace(p); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// firstBroker returns the first address from a comma-separated broker list.
func firstBroker(brokers string) string {
	if bs := splitBrokers(brokers); len(bs) > 0 {
		return bs[0]
	}
	return brokers
}
