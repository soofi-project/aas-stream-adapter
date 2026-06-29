//go:build integration

package nats

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestCheckpointStore_Integration exercises the NATS KV checkpoint store against
// a real broker: bucket provisioning, the Store→Load round-trip across a fresh
// connection (proving durability after a restart), and last-value-wins. One
// server is shared across subtests; each subtest uses its own source key so they
// cannot interfere.
func TestCheckpointStore_Integration(t *testing.T) {
	ctx := context.Background()
	url := itest.StartNATS(ctx, t)

	t.Run("EnsureTopic creates KV bucket", func(t *testing.T) {
		store, err := NewCheckpointStore(CheckpointConfig{
			URL:    url,
			Bucket: "checkpoints-ensure-test",
			Source: "src-a",
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()

		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		// A second call must be idempotent.
		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic (second call): %v", err)
		}
	})

	t.Run("Store then Load round-trips across a new connection", func(t *testing.T) {
		const (
			bucket = "checkpoints-roundtrip-test"
			source = "mongodb-aas-repo"
		)
		want := mirror.Checkpoint([]byte("resume-token-xyz"))

		writer, err := NewCheckpointStore(CheckpointConfig{
			URL:    url,
			Bucket: bucket,
			Source: source,
		})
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

		// A brand-new store (new connection) must recover the checkpoint — this
		// is what the pipeline relies on after a process restart.
		reader, err := NewCheckpointStore(CheckpointConfig{
			URL:    url,
			Bucket: bucket,
			Source: source,
		})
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

	t.Run("last-value-wins", func(t *testing.T) {
		const (
			bucket = "checkpoints-lastwins-test"
			source = "mongodb-aas-repo"
		)
		store, err := NewCheckpointStore(CheckpointConfig{
			URL:    url,
			Bucket: bucket,
			Source: source,
		})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()
		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}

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
	})
}
