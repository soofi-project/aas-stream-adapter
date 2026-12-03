// Package ready lets a process tell its orchestrator that it is observing
// changes, so a dependent service can be started (or released) only after that
// point. The signal is a marker file: written atomically once the process is
// ready, removed at start and at shutdown, and checked by a tiny health check
// that needs no configuration other than the file path.
//
// It is opt-in. With no path configured nothing is written.
package ready

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// EnvVar names the environment variable holding the marker file path.
const EnvVar = "READY_FILE"

// Notifier is embedded by a source to implement mirror.ReadyNotifier. The
// source calls Signal once it is observing changes; the composition root
// registers the callback with OnReady. Either may come first.
type Notifier struct {
	mu    sync.Mutex
	fn    func()
	fired bool
}

// OnReady registers fn, to be called once. If the source already signalled, fn
// runs immediately.
func (n *Notifier) OnReady(fn func()) {
	n.mu.Lock()
	n.fn = fn
	fired := n.fired
	n.mu.Unlock()
	if fired && fn != nil {
		fn()
	}
}

// Signal marks the source as ready and runs the registered callback, if any.
// Later calls do nothing.
func (n *Notifier) Signal() {
	n.mu.Lock()
	if n.fired {
		n.mu.Unlock()
		return
	}
	n.fired = true
	fn := n.fn
	n.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Write creates the marker atomically (temporary file, then rename), so a
// reader never sees a partial file.
func Write(path string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".ready-*")
	if err != nil {
		return fmt.Errorf("ready: create marker: %w", err)
	}
	name := tmp.Name()
	if _, err := tmp.WriteString("ready\n"); err != nil {
		tmp.Close()
		os.Remove(name)
		return fmt.Errorf("ready: write marker: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return fmt.Errorf("ready: close marker: %w", err)
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return fmt.Errorf("ready: publish marker: %w", err)
	}
	return nil
}

// CheckWritable fails when the marker could not be written later: a missing or
// read-only directory would otherwise leave the process running but never
// ready. It creates and removes a temporary file next to the marker, so the
// marker itself never appears early.
func CheckWritable(path string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".ready-probe-*")
	if err != nil {
		return fmt.Errorf("ready: marker directory is not writable: %w", err)
	}
	name := tmp.Name()
	tmp.Close()
	return os.Remove(name)
}

// Remove deletes the marker; a missing file is not an error.
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("ready: remove marker: %w", err)
	}
	return nil
}

// Exists reports whether the marker is present.
func Exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// Healthcheck is the body of the `healthcheck` subcommand: it returns the
// process exit code for the marker path taken from the environment (via getenv).
// 0 means ready; 1 means not ready or not configured.
func Healthcheck(getenv func(string) string) int {
	// Trimmed as config.Load trims it, so both name the same file.
	path := strings.TrimSpace(getenv(EnvVar))
	if path == "" || !Exists(path) {
		return 1
	}
	return 0
}
