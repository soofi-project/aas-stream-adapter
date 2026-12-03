//go:build integration

package nats

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// Provisioning must not reset a stream or bucket the operator configured.
// CreateOrUpdate with only name and subjects set MaxMsgs, MaxAge and the
// description back to the defaults on every start.
func TestProvisioningKeepsOperatorConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	url := itest.StartNATS(ctx, t)
	nc, err := natsclient.Connect(url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	var logs syncBuf
	newPub := func(t *testing.T, stream, subject string) *Publisher {
		t.Helper()
		p, err := New(Config{URL: url, Subject: subject, Stream: stream, Logger: slog.New(slog.NewTextHandler(&logs, nil)), Semantics: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated, Updated: event.IRIChangeTypeUpdated, Deleted: event.IRIChangeTypeDeleted,
		}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { p.Close() })
		return p
	}
	create := func(t *testing.T, cfg jetstream.StreamConfig) {
		t.Helper()
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			t.Fatalf("CreateStream %s: %v", cfg.Name, err)
		}
	}
	info := func(t *testing.T, name string) jetstream.StreamConfig {
		t.Helper()
		s, err := js.Stream(ctx, name)
		if err != nil {
			t.Fatalf("Stream %s: %v", name, err)
		}
		return s.CachedInfo().Config
	}
	assertLimits := func(t *testing.T, got jetstream.StreamConfig, msgs int64, age time.Duration, desc string) {
		t.Helper()
		if got.MaxMsgs != msgs || got.MaxAge != age || got.Description != desc {
			t.Errorf("MaxMsgs=%d MaxAge=%v Description=%q, want %d %v %q", got.MaxMsgs, got.MaxAge, got.Description, msgs, age, desc)
		}
	}

	t.Run("existing stream with the subject", func(t *testing.T) {
		create(t, jetstream.StreamConfig{Name: "OPS-A", Subjects: []string{"ops.a"}, MaxMsgs: 100, MaxAge: time.Hour, Description: "set by ops"})
		if err := newPub(t, "OPS-A", "ops.a").EnsureStream(ctx); err != nil {
			t.Fatalf("EnsureStream: %v", err)
		}
		assertLimits(t, info(t, "OPS-A"), 100, time.Hour, "set by ops")
	})

	t.Run("existing stream without the subject", func(t *testing.T) {
		create(t, jetstream.StreamConfig{Name: "OPS-B", Subjects: []string{"ops.other"}, MaxMsgs: 50, MaxAge: time.Hour, Description: "set by ops"})
		if err := newPub(t, "OPS-B", "ops.b").EnsureStream(ctx); err != nil {
			t.Fatalf("EnsureStream: %v", err)
		}
		got := info(t, "OPS-B")
		assertLimits(t, got, 50, time.Hour, "set by ops")
		if !slices.Contains(got.Subjects, "ops.other") || !slices.Contains(got.Subjects, "ops.b") {
			t.Errorf("subjects = %v, want ops.other and ops.b", got.Subjects)
		}
		if !strings.Contains(logs.String(), "adding subject to existing stream") {
			t.Errorf("no warning about the added subject; log: %s", logs.String())
		}
	})

	t.Run("existing stream whose wildcard covers the subject", func(t *testing.T) {
		create(t, jetstream.StreamConfig{Name: "OPS-C", Subjects: []string{"ops.c.>"}, MaxMsgs: 10})
		p := newPub(t, "OPS-C", "ops.c.line1")
		if err := p.EnsureStream(ctx); err != nil {
			t.Fatalf("EnsureStream: %v", err)
		}
		if got := info(t, "OPS-C").Subjects; !slices.Equal(got, []string{"ops.c.>"}) {
			t.Errorf("subjects = %v, want [ops.c.>] unchanged", got)
		}
	})

	t.Run("routed subject stream", func(t *testing.T) {
		const subject = "ops.routed"
		create(t, jetstream.StreamConfig{Name: routedStreamName(subject), Subjects: []string{subject}, MaxMsgs: 7, MaxAge: time.Minute})
		if err := newPub(t, "OPS-D", "ops.d").EnsureSubjectStream(ctx, subject); err != nil {
			t.Fatalf("EnsureSubjectStream: %v", err)
		}
		assertLimits(t, info(t, routedStreamName(subject)), 7, time.Minute, "")
	})

	t.Run("missing stream is created", func(t *testing.T) {
		if err := newPub(t, "OPS-E", "ops.e").EnsureStream(ctx); err != nil {
			t.Fatalf("EnsureStream: %v", err)
		}
		if got := info(t, "OPS-E").Subjects; !slices.Equal(got, []string{"ops.e"}) {
			t.Errorf("subjects = %v, want [ops.e]", got)
		}
	})

	t.Run("existing KV bucket", func(t *testing.T) {
		if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "ops-checkpoints", History: 5, TTL: time.Hour, Description: "set by ops"}); err != nil {
			t.Fatalf("CreateKeyValue: %v", err)
		}
		store, err := NewCheckpointStore(CheckpointConfig{URL: url, Bucket: "ops-checkpoints", Source: "src"})
		if err != nil {
			t.Fatalf("NewCheckpointStore: %v", err)
		}
		defer store.Close()
		if err := store.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		kv, err := js.KeyValue(ctx, "ops-checkpoints")
		if err != nil {
			t.Fatalf("KeyValue: %v", err)
		}
		st, err := kv.Status(ctx)
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if st.History() != 5 || st.TTL() != time.Hour {
			t.Errorf("History=%d TTL=%v, want 5 and 1h", st.History(), st.TTL())
		}
	})
}

// syncBuf is a bytes.Buffer safe for concurrent log writes.
type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
