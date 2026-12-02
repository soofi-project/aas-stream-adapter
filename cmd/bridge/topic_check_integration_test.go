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

// A BasicEventElement whose messageTopic the sink cannot publish on (#283)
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

	// The pipeline handles changes in order: once a change of smGood written
	// after one of smBad arrives, the smBad change was routed (and skipped)
	// before it, without ending the run.
	touch := 0
	itest.Eventually(t, 90*time.Second, func() error {
		touch++
		for _, id := range []string{smBad, smGood} {
			if _, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: id}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "submodelElements.0.value", Value: fmt.Sprint(touch)}}}}); err != nil {
				return err
			}
		}
		select {
		case err := <-errCh:
			return fmt.Errorf("bridge stopped: %w", err)
		default:
		}
		_, err := tryFindNATSMessage(natsURL, goodTopc, 2*time.Second)
		return err
	})

	if !strings.Contains(logs.String(), "messageTopic its sink cannot publish on") {
		t.Errorf("no warning for the rejected topic; log:\n%s", logs.String())
	}
	if n := strings.Count(logs.String(), "messageTopic its sink cannot publish on"); n != 1 {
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
