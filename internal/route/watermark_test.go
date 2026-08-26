package route

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

// numericCompare orders plain unpadded-integer commit IDs, mirroring the
// numeric-not-lexical comparators the real backends use (mongo/cdc,
// postgres/cdc CompareCommitID) without pulling in either package.
func numericCompare(a, b string) int {
	av, aErr := strconv.Atoi(a)
	bv, bErr := strconv.Atoi(b)
	if aErr != nil || bErr != nil {
		return strings.Compare(a, b)
	}
	switch {
	case av < bv:
		return -1
	case av > bv:
		return 1
	default:
		return 0
	}
}

func TestWatermarkAwaitReturnsImmediatelyForAlreadyPassedCommit(t *testing.T) {
	w := NewWatermark(numericCompare)
	w.Advance("10")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := w.Await(ctx, "5", time.Second); err != nil {
		t.Fatalf("Await = %v, want nil (5 already passed by watermark 10)", err)
	}
	// Equal to the current watermark also counts as passed.
	if err := w.Await(ctx, "10", time.Second); err != nil {
		t.Fatalf("Await(equal) = %v, want nil", err)
	}
}

func TestWatermarkAwaitReleasesOnceAdvancePassesTarget(t *testing.T) {
	w := NewWatermark(numericCompare)

	done := make(chan error, 1)
	go func() {
		done <- w.Await(context.Background(), "10", 2*time.Second)
	}()

	// Give the waiter a moment to block, then advance past its target in
	// two steps so the test also exercises the multi-wakeup loop.
	time.Sleep(20 * time.Millisecond)
	w.Advance("5")
	select {
	case err := <-done:
		t.Fatalf("Await returned early with %v after an insufficient Advance", err)
	case <-time.After(20 * time.Millisecond):
	}

	w.Advance("10")
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Await = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Await did not return after Advance passed its target")
	}
}

func TestWatermarkAwaitReturnsCtxErrOnCancellation(t *testing.T) {
	w := NewWatermark(numericCompare)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- w.Await(ctx, "10", 5*time.Second)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Await = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Await did not return after ctx cancellation")
	}
}

func TestWatermarkAwaitReturnsErrWatermarkTimeoutOnExpiry(t *testing.T) {
	w := NewWatermark(numericCompare)
	err := w.Await(context.Background(), "10", 30*time.Millisecond)
	if !errors.Is(err, ErrWatermarkTimeout) {
		t.Fatalf("Await = %v, want ErrWatermarkTimeout", err)
	}
}

func TestWatermarkAdvanceIgnoresEmptyAndStaleCommitIDs(t *testing.T) {
	w := NewWatermark(numericCompare)
	w.Advance("10")
	w.Advance("")  // no-op
	w.Advance("5") // stale, must not regress the watermark

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := w.Await(ctx, "10", time.Second); err != nil {
		t.Fatalf("Await = %v, want nil (watermark must still be at 10)", err)
	}
}

func TestWatermarkAwaitEmptyCommitIDAlwaysSatisfied(t *testing.T) {
	w := NewWatermark(numericCompare)
	// No Advance call at all: an empty commitID has nothing to wait for.
	if err := w.Await(context.Background(), "", time.Millisecond); err != nil {
		t.Fatalf("Await(\"\") = %v, want nil", err)
	}
}
