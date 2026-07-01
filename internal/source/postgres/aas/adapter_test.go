package aas

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

func TestAdapterImplementsSourceAdapter(t *testing.T) {
	a := &Adapter{}
	var _ mirror.SourceAdapter = a
	// Compile-time check: if Adapter does not implement SourceAdapter,
	// this file won't compile.
}

func TestSurrogateCacheSetGet(t *testing.T) {
	c := newSurrogateCache()
	c.Set("1", "https://example.com/aas/1")
	c.Set("2", "https://example.com/aas/2")

	val, ok := c.Get("1")
	if !ok {
		t.Fatal("expected to find key 1")
	}
	if val != "https://example.com/aas/1" {
		t.Errorf("got %q, want https://example.com/aas/1", val)
	}
}

func TestSurrogateCacheGetUnknown(t *testing.T) {
	c := newSurrogateCache()
	_, ok := c.Get("999")
	if ok {
		t.Error("expected false for unknown key")
	}
}

func TestSurrogateCacheOverwrite(t *testing.T) {
	c := newSurrogateCache()
	c.Set("1", "old-value")
	c.Set("1", "new-value")

	val, ok := c.Get("1")
	if !ok {
		t.Fatal("expected to find key 1 after overwrite")
	}
	if val != "new-value" {
		t.Errorf("got %q, want new-value", val)
	}
}

func TestSurrogateCacheConcurrentSafe(t *testing.T) {
	c := newSurrogateCache()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			c.Set("key", "val")
		}
		done <- struct{}{}
	}()
	go func() {
		for i := 0; i < 100; i++ {
			c.Get("key")
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

func TestSurrogateCacheEntryOrderPreserved(t *testing.T) {
	c := newSurrogateCache()
	c.Set("1", "first")
	c.Set("2", "second")

	v1, _ := c.Get("1")
	v2, _ := c.Get("2")

	if v1 != "first" || v2 != "second" {
		t.Errorf("got %q/%q, want first/second", v1, v2)
	}
}
