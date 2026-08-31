package route

import (
	"sync"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

func TestObservedCache_NilCache_AlwaysMisses(t *testing.T) {
	var c *ObservedCache
	if _, ok := c.Get("Submodel", "urn:sm:1", ""); ok {
		t.Fatal("Get on a nil cache should always miss")
	}
	// Must not panic.
	c.RefreshSubmodel("urn:sm:1", nil, nil)
	c.RemoveTarget("urn:sm:1")
}

func TestObservedCache_Empty_Misses(t *testing.T) {
	c := NewObservedCache()
	if _, ok := c.Get("Submodel", "urn:sm:1", ""); ok {
		t.Fatal("Get on an empty cache should miss")
	}
}

func TestObservedCache_RefreshSubmodel_SubmodelKind(t *testing.T) {
	c := NewObservedCache()
	sm := aastypes.NewSubmodel("urn:sm:1")
	reg := mkElem("urn:sm:1", "", "t1")

	c.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})

	state, ok := c.Get("Submodel", "urn:sm:1", "")
	if !ok {
		t.Fatal("expected a cache hit for the whole-submodel registration")
	}
	if state.submodel != sm {
		t.Error("submodel field does not hold the refreshed document")
	}
	if state.element != nil {
		t.Error("element field should be unset for a Submodel-kind entry")
	}
}

func TestObservedCache_RefreshSubmodel_ElementKind(t *testing.T) {
	c := NewObservedCache()
	sm := aastypes.NewSubmodel("urn:sm:1")
	target := buildSMC("SMC_1", buildProp("P"))
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{target})
	reg := mkElem("urn:sm:1", "SMC_1", "t1")

	c.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})

	state, ok := c.Get("SubmodelElement", "urn:sm:1", "SMC_1")
	if !ok {
		t.Fatal("expected a cache hit for the SMC_1 registration")
	}
	if state.element == nil || *state.element.IDShort() != "SMC_1" {
		t.Errorf("element = %v, want the resolved SMC_1 subtree", state.element)
	}
	if state.submodel != nil {
		t.Error("submodel field should be unset for a SubmodelElement-kind entry")
	}
}

func TestObservedCache_RefreshSubmodel_Replaces(t *testing.T) {
	c := NewObservedCache()
	sm1 := aastypes.NewSubmodel("urn:sm:1")
	reg := mkElem("urn:sm:1", "", "t1")
	c.RefreshSubmodel("urn:sm:1", sm1, []scanner.DiscoveredEventElement{reg})

	sm2 := aastypes.NewSubmodel("urn:sm:1")
	c.RefreshSubmodel("urn:sm:1", sm2, []scanner.DiscoveredEventElement{reg})

	state, ok := c.Get("Submodel", "urn:sm:1", "")
	if !ok {
		t.Fatal("expected a cache hit after the second refresh")
	}
	if state.submodel != sm2 {
		t.Error("second RefreshSubmodel should replace, not merge with, the first document")
	}
}

func TestObservedCache_RefreshSubmodel_PrunesStaleEntries(t *testing.T) {
	c := NewObservedCache()
	sm := aastypes.NewSubmodel("urn:sm:1")
	regA := mkElem("urn:sm:1", "A", "tA")
	regB := mkElem("urn:sm:1", "B", "tB")
	c.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{regA, regB})

	// Second refresh no longer carries regB's registration -- its entry must
	// be pruned while regA's is kept.
	c.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{regA})

	if _, ok := c.Get("SubmodelElement", "urn:sm:1", "A"); !ok {
		t.Error("regA's entry should still be present")
	}
	if _, ok := c.Get("SubmodelElement", "urn:sm:1", "B"); ok {
		t.Error("regB's entry should have been pruned")
	}
}

func TestObservedCache_RemoveTarget_ClearsOnlyItsTarget(t *testing.T) {
	c := NewObservedCache()
	sm1 := aastypes.NewSubmodel("urn:sm:1")
	sm2 := aastypes.NewSubmodel("urn:sm:2")
	reg1 := mkElem("urn:sm:1", "", "t1")
	reg2 := mkElem("urn:sm:2", "", "t2")
	c.RefreshSubmodel("urn:sm:1", sm1, []scanner.DiscoveredEventElement{reg1})
	c.RefreshSubmodel("urn:sm:2", sm2, []scanner.DiscoveredEventElement{reg2})

	c.RemoveTarget("urn:sm:1")

	if _, ok := c.Get("Submodel", "urn:sm:1", ""); ok {
		t.Error("urn:sm:1's entry should have been removed")
	}
	if _, ok := c.Get("Submodel", "urn:sm:2", ""); !ok {
		t.Error("urn:sm:2's entry should be unaffected")
	}
}

func TestObservedCache_ConcurrentGetAndRefresh(t *testing.T) {
	c := NewObservedCache()
	reg := mkElem("urn:sm:1", "", "t1")

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			sm := aastypes.NewSubmodel("urn:sm:1")
			c.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})
		}(i)
		go func() {
			defer wg.Done()
			c.Get("Submodel", "urn:sm:1", "")
		}()
	}
	wg.Wait()
}
