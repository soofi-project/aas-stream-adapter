//go:build integration

package kafka

import (
	"context"
	"fmt"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// freshTopics is how many new topics each test provisions. One produce right
// after a create does not always hit the window before the partition leader
// is elected; many in a row make a missing wait show.
const freshTopics = 20

// The first Store must succeed right after EnsureTopic. kafka-go does not
// retry "Unknown Topic Or Partition", and in the bridge a failed first Store
// stops the pipeline; the restart finds no checkpoint, starts live and skips
// every change made in between.
func TestCheckpointStore_Integration_StoreRightAfterEnsureTopic(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafka(ctx, t)

	failed := 0
	for i := 0; i < freshTopics; i++ {
		topic := fmt.Sprintf("checkpoints-fresh-%d", i)
		store, err := NewCheckpointStore(CheckpointConfig{URL: brokers, Topic: topic, Source: "src"})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic %s: %v", topic, err)
		}
		if err := store.Store(ctx, mirror.Checkpoint("cp")); err != nil {
			failed++
			t.Errorf("Store right after EnsureTopic on %s: %v", topic, err)
		}
		store.Close()
	}
	t.Logf("%d of %d first stores failed", failed, freshTopics)
}

// The same holds for the publisher's own topic: the first Publish follows
// EnsureTopic without delay.
func TestPublisher_Integration_PublishRightAfterEnsureTopic(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafka(ctx, t)

	failed := 0
	for i := 0; i < freshTopics; i++ {
		topic := fmt.Sprintf("events-fresh-%d", i)
		p, err := New(Config{
			URL:   brokers,
			Topic: topic,
			Semantics: event.ChangeTypeSemantics{
				Created: event.IRIChangeTypeCreated,
				Updated: event.IRIChangeTypeUpdated,
				Deleted: event.IRIChangeTypeDeleted,
			},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := p.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic %s: %v", topic, err)
		}
		ev := &event.AasEvent{
			Type:      event.AasCreated,
			AAS:       aastypes.NewAssetAdministrationShell(fmt.Sprintf("urn:aas:fresh:%d", i), aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
			Timestamp: time.Now().UTC(),
		}
		if err := p.Publish(ctx, ev, event.Envelope{}); err != nil {
			failed++
			t.Errorf("Publish right after EnsureTopic on %s: %v", topic, err)
		}
		p.Close()
	}
	t.Logf("%d of %d first publishes failed", failed, freshTopics)
}
