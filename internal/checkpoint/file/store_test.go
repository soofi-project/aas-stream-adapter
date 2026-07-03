package file

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Compile-time assertion that Store satisfies mirror.CheckpointStore.
var _ mirror.CheckpointStore = (*Store)(nil)

func TestNew_EmptyPath(t *testing.T) {
	if _, err := New(""); err == nil {
		t.Fatal("New(\"\") succeeded, want error")
	}
}

func TestLoad_NoFile(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "checkpoint"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Fatalf("Load on missing file = %q, want nil", cp)
	}
}

func TestStoreLoad_Roundtrip(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "checkpoint"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	want := mirror.Checkpoint("resume-token-bytes")
	if err := s.Store(context.Background(), want); err != nil {
		t.Fatalf("Store: %v", err)
	}
	got, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("Load = %q, want %q", got, want)
	}
}

func TestStore_Overwrites(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "checkpoint"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := s.Store(ctx, mirror.Checkpoint("first")); err != nil {
		t.Fatalf("Store first: %v", err)
	}
	if err := s.Store(ctx, mirror.Checkpoint("second")); err != nil {
		t.Fatalf("Store second: %v", err)
	}
	got, err := s.Load(ctx)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(got) != "second" {
		t.Fatalf("Load = %q, want %q", got, "second")
	}
}

func TestNew_CreatesParentDir(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "dir", "checkpoint")
	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Store(context.Background(), mirror.Checkpoint("tok")); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("checkpoint file not created: %v", err)
	}
}

func TestStore_LeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := New(filepath.Join(dir, "checkpoint"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := s.Store(ctx, mirror.Checkpoint("first")); err != nil {
		t.Fatalf("Store first: %v", err)
	}
	if err := s.Store(ctx, mirror.Checkpoint("second")); err != nil {
		t.Fatalf("Store second: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "checkpoint" {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("dir contains %v, want only [checkpoint]", names)
	}
}

func TestClose_IsNoOp(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "checkpoint"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
