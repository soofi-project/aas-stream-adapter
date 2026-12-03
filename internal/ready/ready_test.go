package ready

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestWriteIsAtomicAndRemoveIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ready")

	if Exists(path) {
		t.Fatal("marker must not exist before Write")
	}
	if err := Write(path); err != nil {
		t.Fatal(err)
	}
	if !Exists(path) {
		t.Fatal("marker missing after Write")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
	if err := Remove(path); err != nil {
		t.Fatal(err)
	}
	if Exists(path) {
		t.Fatal("marker still there after Remove")
	}
	if err := Remove(path); err != nil {
		t.Fatalf("second Remove: %v", err)
	}
}

func TestWriteIntoMissingDirectoryFails(t *testing.T) {
	if err := Write(filepath.Join(t.TempDir(), "nope", "ready")); err == nil {
		t.Fatal("want an error for a missing directory")
	}
}

func TestHealthcheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready")
	env := func(v string) func(string) string {
		return func(string) string { return v }
	}
	if got := Healthcheck(env("")); got != 1 {
		t.Errorf("unset READY_FILE: exit %d, want 1", got)
	}
	if got := Healthcheck(env(path)); got != 1 {
		t.Errorf("no marker: exit %d, want 1", got)
	}
	if err := Write(path); err != nil {
		t.Fatal(err)
	}
	if got := Healthcheck(env(path)); got != 0 {
		t.Errorf("marker present: exit %d, want 0", got)
	}
	// config.Load trims READY_FILE, so the health check must find the same
	// file for a value with surrounding whitespace.
	if got := Healthcheck(env(" " + path + "	")); got != 0 {
		t.Errorf("marker present, READY_FILE with whitespace: exit %d, want 0", got)
	}
}

func TestNotifierSignalAfterRegistration(t *testing.T) {
	var n Notifier
	var calls atomic.Int32
	n.OnReady(func() { calls.Add(1) })
	n.Signal()
	n.Signal()
	if calls.Load() != 1 {
		t.Fatalf("callback ran %d times, want 1", calls.Load())
	}
}

func TestNotifierRegistrationAfterSignal(t *testing.T) {
	var n Notifier
	n.Signal()
	var calls atomic.Int32
	n.OnReady(func() { calls.Add(1) })
	if calls.Load() != 1 {
		t.Fatalf("late registration ran callback %d times, want 1", calls.Load())
	}
}

func TestNotifierWithoutCallback(t *testing.T) {
	var n Notifier
	n.Signal() // must not panic
}

func TestCheckWritable(t *testing.T) {
	dir := t.TempDir()
	if err := CheckWritable(filepath.Join(dir, "ready")); err != nil {
		t.Fatalf("writable directory: %v", err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("probe left files behind: %v", entries)
	}
	if err := CheckWritable(filepath.Join(dir, "missing", "ready")); err == nil {
		t.Fatal("want an error for a missing directory")
	}
}
