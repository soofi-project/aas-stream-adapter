//go:build integration

package itest

import (
	"context"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// TestStartKafkaPausable checks the pause helper itself: a write to the
// paused broker fails, and after unpause the same writer delivers.
func TestStartKafkaPausable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	brokers, pause, unpause := StartKafkaPausable(ctx, t)
	const topic = "itest-pausable"
	CreateTopic(t, brokers, topic, 1)
	w := &kafkago.Writer{Addr: kafkago.TCP(splitBrokers(brokers)...), Topic: topic, BatchSize: 1, RequiredAcks: kafkago.RequireAll}
	defer w.Close()
	write := func(value string, timeout time.Duration) error {
		wctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return w.WriteMessages(wctx, kafkago.Message{Value: []byte(value)})
	}

	Eventually(t, 30*time.Second, func() error { return write("before", 5*time.Second) })

	pause()
	pause() // idempotent
	if err := write("paused", 5*time.Second); err == nil {
		t.Fatal("write to the paused broker succeeded, want an error")
	}

	unpause()
	unpause() // idempotent
	Eventually(t, 60*time.Second, func() error { return write("after", 5*time.Second) })

	var values []string
	for _, m := range DrainKafkaMessages(t, brokers, topic, 2*time.Second) {
		values = append(values, string(m.Value))
	}
	if len(values) == 0 || values[0] != "before" || values[len(values)-1] != "after" {
		t.Errorf("topic holds %v, want \"before\" first and \"after\" last", values)
	}
}
