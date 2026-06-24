//go:build integration

package kafka

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestCheckpointStore_Integration exercises the Kafka checkpoint store against
// a real broker: topic provisioning, the Store→Load round-trip across a fresh
// connection (proving Load reads partition 0 from offset 0), and last-value-wins
// including a tombstone. One broker is shared across the subtests; each subtest
// uses its own topic so they cannot interfere.
func TestCheckpointStore_Integration(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafka(ctx, t)

	t.Run("EnsureTopic provisions a compacted topic", func(t *testing.T) {
		const topic = "checkpoints-compact-test"
		store, err := NewCheckpointStore(CheckpointConfig{URL: brokers, Topic: topic, Source: "src-a"})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()

		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		if got := itest.TopicCleanupPolicy(t, brokers, topic); got != "compact" {
			t.Errorf("cleanup.policy = %q, want compact", got)
		}
	})

	t.Run("Store then Load round-trips across a new connection", func(t *testing.T) {
		const (
			topic  = "checkpoints-roundtrip-test"
			source = "mongodb-aas-repo"
		)
		want := mirror.Checkpoint([]byte("resume-token-xyz"))

		writer, err := NewCheckpointStore(CheckpointConfig{URL: brokers, Topic: topic, Source: source})
		if err != nil {
			t.Fatalf("NewCheckpointStore (writer): %v", err)
		}
		if err := writer.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		if err := writer.Store(ctx, want); err != nil {
			t.Fatalf("Store: %v", err)
		}
		writer.Close()

		// A brand-new store (new reader/writer, new connection) must recover the
		// checkpoint, which is what the pipeline relies on after a restart.
		reader, err := NewCheckpointStore(CheckpointConfig{URL: brokers, Topic: topic, Source: source})
		if err != nil {
			t.Fatalf("NewCheckpointStore (reader): %v", err)
		}
		defer reader.Close()

		itest.Eventually(t, 15*time.Second, func() error {
			cp, err := reader.Load(ctx)
			if err != nil {
				return err
			}
			if !bytes.Equal(cp, want) {
				return fmt.Errorf("loaded %q, want %q", cp, want)
			}
			return nil
		})
	})

	t.Run("Load returns the last value written, including tombstone", func(t *testing.T) {
		const (
			topic  = "checkpoints-lastwins-test"
			source = "mongodb-aas-repo"
		)
		store, err := NewCheckpointStore(CheckpointConfig{URL: brokers, Topic: topic, Source: source})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()
		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}

		// Two values for the same key: Load must return the last one.
		if err := store.Store(ctx, mirror.Checkpoint([]byte("first"))); err != nil {
			t.Fatalf("Store first: %v", err)
		}
		if err := store.Store(ctx, mirror.Checkpoint([]byte("second"))); err != nil {
			t.Fatalf("Store second: %v", err)
		}
		itest.Eventually(t, 15*time.Second, func() error {
			cp, err := store.Load(ctx)
			if err != nil {
				return err
			}
			if string(cp) != "second" {
				return fmt.Errorf("loaded %q, want \"second\"", cp)
			}
			return nil
		})

		// A tombstone (nil value) is the last record ⇒ Load reports "no checkpoint".
		if err := store.Store(ctx, nil); err != nil {
			t.Fatalf("Store tombstone: %v", err)
		}
		itest.Eventually(t, 15*time.Second, func() error {
			cp, err := store.Load(ctx)
			if err != nil {
				return err
			}
			if cp != nil {
				return fmt.Errorf("loaded %q after tombstone, want nil", cp)
			}
			return nil
		})
	})
}
