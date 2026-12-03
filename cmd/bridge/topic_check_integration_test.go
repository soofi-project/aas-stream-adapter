//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// syncBuffer is a bytes.Buffer safe for the bridge's concurrent log writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A BasicEventElement whose messageTopic the sink cannot publish on
// is skipped with a warning; the bridge keeps running and routes the other
// BEEs. Before the fix the failed publish ended the pipeline, and with it
// every pipeline of the bridge, and a restart replayed the same event.
func TestBridgeSkipsBEEWithTopicTheSinkRejects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	mongoURI := itest.StartMongo(ctx, t)
	natsURL := itest.StartNATS(ctx, t)
	coll := connectColl(ctx, t, mongoURI)

	const (
		smBad    = "https://example.com/sm/topic-bad"
		smGood   = "https://example.com/sm/topic-good"
		badTopic = "plant line1" // whitespace: not a NATS subject
		goodTopc = "bee.itest.good"
	)
	for _, d := range []struct{ id, prop, topic string }{{smBad, "Temperature", badTopic}, {smGood, "Pressure", goodTopc}} {
		if _, err := coll.InsertOne(ctx, itest.SubmodelWithBEEDoc(t, d.id, d.prop, d.topic)); err != nil {
			t.Fatalf("InsertOne %s: %v", d.id, err)
		}
	}

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := &config.Config{
		Source: config.SourceConfig{
			Type:     config.SourceMongoDB,
			Entity:   config.EntitySubmodel,
			URI:      mongoURI,
			Database: itestDatabase,
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: "bridge-topic-check"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: "bridge-topic-check-checkpoints"},
		Encoding:   config.EncodingJSON,
	}
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	runCtx, stop := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go watchRun(t, runCtx, cfg, logger, errCh)
	t.Cleanup(func() {
		stop()
		select {
		case <-errCh:
		case <-time.After(15 * time.Second):
		}
	})

	// The bridge has no readiness signal, so rounds written before its change
	// stream opens are not observed, and a stream can open between the two
	// updates of one round. A good message alone therefore proves nothing
	// about the bad change. Two phases instead.
	touch := 0
	bump := func(id string) error {
		touch++
		_, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: id}},
			bson.D{{Key: "$set", Value: bson.D{{Key: "submodelElements.0.value", Value: fmt.Sprint(touch)}}}})
		return err
	}
	running := func() error {
		select {
		case err := <-errCh:
			return fmt.Errorf("bridge stopped: %w", err)
		default:
			return nil
		}
	}
	const warning = "messageTopic its sink cannot publish on"

	// Phase 1: the bad change is routed and skipped with a warning. The good
	// update keeps the stream busy and creates the good subject's stream.
	// One round per second at most, so the backlog stays small.
	var lastRound time.Time
	itest.Eventually(t, 90*time.Second, func() error {
		if time.Since(lastRound) >= time.Second {
			lastRound = time.Now()
			for _, id := range []string{smBad, smGood} {
				if err := bump(id); err != nil {
					return err
				}
			}
		}
		if err := running(); err != nil {
			return err
		}
		if !strings.Contains(logs.String(), warning) {
			return errors.New("bad change not routed yet")
		}
		return nil
	})

	// Phase 2: after the skip, a new good change still arrives. The count is
	// taken once it has stopped growing, so phase-1 rounds still in flight
	// cannot pass for the new change.
	var before uint64
	changed := time.Now()
	itest.Eventually(t, 30*time.Second, func() error {
		n, err := natsSubjectCount(ctx, natsURL, goodTopc)
		if err != nil {
			return err
		}
		if n != before || n == 0 {
			before, changed = n, time.Now()
		}
		if time.Since(changed) < 2*time.Second {
			return fmt.Errorf("count %d changed within the last 2s", n)
		}
		return nil
	})
	if err := bump(smGood); err != nil {
		t.Fatalf("update %s: %v", smGood, err)
	}
	itest.Eventually(t, 30*time.Second, func() error {
		if err := running(); err != nil {
			return err
		}
		n, err := natsSubjectCount(ctx, natsURL, goodTopc)
		if err != nil {
			return err
		}
		if n <= before {
			return fmt.Errorf("%d messages on %s, want more than %d", n, goodTopc, before)
		}
		return nil
	})

	if n := strings.Count(logs.String(), warning); n != 1 {
		t.Errorf("rejected-topic warning logged %d times over %d changes, want once", n, touch)
	}

	// The rejected BEE stays in the index, so its submodel's changes are not
	// mistaken for a registration gap.
	if strings.Contains(logs.String(), "possible registration gap") {
		t.Errorf("rejected topic reported as a registration gap; log:\n%s", logs.String())
	}

	stop()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run = %v, want nil or context.Canceled", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for bridge to stop")
	}
}

// natsSubjectCount returns how many messages the stream holding subject
// stores for it.
func natsSubjectCount(ctx context.Context, url, subject string) (uint64, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return 0, err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return 0, err
	}
	name, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		return 0, fmt.Errorf("stream for subject %q: %w", subject, err)
	}
	stream, err := js.Stream(ctx, name)
	if err != nil {
		return 0, err
	}
	info, err := stream.Info(ctx, jetstream.WithSubjectFilter(subject))
	if err != nil {
		return 0, err
	}
	return info.State.Subjects[subject], nil
}
