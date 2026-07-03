// Package file implements mirror.CheckpointStore on the local filesystem,
// for components that have no broker to persist their stream position in —
// e.g. the BasicEventElement index maintainer (#39), which must remember the
// change-stream resume token across restarts.
//
// Unlike the broker-backed stores (kafka/nats/mqtt), a file store makes the
// pod stateful: the checkpoint path must live on a volume that survives
// restarts for the persisted position to be of any use.
package file

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Store persists a single checkpoint blob in a file at a fixed path.
type Store struct {
	path string
}

// Compile-time assertion that Store satisfies mirror.CheckpointStore.
var _ mirror.CheckpointStore = (*Store)(nil)

// New returns a Store persisting to path, creating the parent directory if
// necessary. The file itself is only created on the first Store call.
func New(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("checkpoint/file: path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("checkpoint/file: create parent directory: %w", err)
	}
	return &Store{path: path}, nil
}

// Load implements mirror.CheckpointStore. A missing or empty file means no
// checkpoint has been stored yet and yields (nil, nil).
func (s *Store) Load(_ context.Context) (mirror.Checkpoint, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("checkpoint/file: read %s: %w", s.path, err)
	}
	if len(data) == 0 {
		return nil, nil
	}
	return mirror.Checkpoint(data), nil
}

// Store implements mirror.CheckpointStore. The write is atomic: the blob goes
// to a temp file in the same directory, is synced, and then renamed over the
// target, so a crash mid-write never leaves a truncated checkpoint behind.
func (s *Store) Store(_ context.Context, cp mirror.Checkpoint) error {
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(s.path)+".tmp*")
	if err != nil {
		return fmt.Errorf("checkpoint/file: create temp file: %w", err)
	}
	tmpName := tmp.Name()
	// Clean the temp file up on any error path; os.Remove after a successful
	// rename fails silently, which is fine.
	defer os.Remove(tmpName)

	if _, err := tmp.Write(cp); err != nil {
		tmp.Close()
		return fmt.Errorf("checkpoint/file: write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("checkpoint/file: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("checkpoint/file: close temp file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("checkpoint/file: rename temp file: %w", err)
	}
	return nil
}

// Close implements mirror.CheckpointStore. The store holds no open resources,
// so Close is a no-op and safe to call multiple times.
func (s *Store) Close() error { return nil }
