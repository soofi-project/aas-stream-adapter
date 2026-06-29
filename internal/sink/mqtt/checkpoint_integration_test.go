//go:build integration

package mqtt

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestCheckpointStore_Integration exercises the MQTT retained-message
// checkpoint store against a real Mosquitto broker: first-start returns nil,
// the Store→Load round-trip across a fresh connection (proving durability
// after a restart), and last-value-wins via retained overwrite. One broker is
// shared across subtests; each uses its own source suffix so they cannot
// interfere.
func TestCheckpointStore_Integration(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)

	// Shorter LoadTimeout than the production default: the broker is local, so
	// a retained message (when present) arrives in microseconds. Keeping the
	// timeout tight makes the first-start case return promptly instead of
	// blocking the test for five seconds per Load.
	const loadTimeout = 500 * time.Millisecond

	t.Run("Load returns nil on first start", func(t *testing.T) {
		store, err := NewCheckpointStore(CheckpointConfig{
			URL:         url,
			Source:      "src-first-start",
			LoadTimeout: loadTimeout,
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()

		cp, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if cp != nil {
			t.Errorf("Load = %q, want nil for a topic with no retained message yet", cp)
		}
	})

	t.Run("Store then Load round-trips across a new connection", func(t *testing.T) {
		const source = "src-roundtrip"
		want := mirror.Checkpoint([]byte("resume-token-xyz"))

		writer, err := NewCheckpointStore(CheckpointConfig{
			URL:         url,
			Source:      source,
			LoadTimeout: loadTimeout,
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore (writer): %v", err)
		}
		if err := writer.Store(ctx, want); err != nil {
			t.Fatalf("Store: %v", err)
		}
		writer.Close()

		// A brand-new store (new connection, fresh subscribe) must recover the
		// checkpoint from the retained message the broker held onto after the
		// writer disconnected. This is the durability contract the pipeline
		// relies on after a process restart.
		reader, err := NewCheckpointStore(CheckpointConfig{
			URL:         url,
			Source:      source,
			LoadTimeout: loadTimeout,
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore (reader): %v", err)
		}
		defer reader.Close()

		itest.Eventually(t, 5*time.Second, func() error {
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

	t.Run("last-value-wins", func(t *testing.T) {
		const source = "src-lastwins"
		store, err := NewCheckpointStore(CheckpointConfig{
			URL:         url,
			Source:      source,
			LoadTimeout: loadTimeout,
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()

		if err := store.Store(ctx, mirror.Checkpoint([]byte("first"))); err != nil {
			t.Fatalf("Store first: %v", err)
		}
		if err := store.Store(ctx, mirror.Checkpoint([]byte("second"))); err != nil {
			t.Fatalf("Store second: %v", err)
		}

		// The second Store overwrites the retained value of the first; Load
		// must observe only "second". Retained semantics guarantee the broker
		// keeps exactly one value per topic, mirroring Kafka compacted and
		// NATS KV History:1.
		itest.Eventually(t, 5*time.Second, func() error {
			cp, err := store.Load(ctx)
			if err != nil {
				return err
			}
			if string(cp) != "second" {
				return fmt.Errorf("loaded %q, want \"second\"", cp)
			}
			return nil
		})
	})
}
