package replica

import (
	"context"
	"testing"
)

func TestCommitMemo(t *testing.T) {
	if CommitMemoFrom(context.Background()) != nil {
		t.Fatal("memo outside the Derive phase")
	}
	var none *CommitMemo
	none.Store("k", 1)
	if _, ok := none.Load("k"); ok {
		t.Fatal("nil memo remembered a value")
	}

	ctx := WithCommitMemo(context.Background())
	m := CommitMemoFrom(ctx)
	if m == nil {
		t.Fatal("no memo after WithCommitMemo")
	}
	m.Store("k", 1)
	if v, ok := CommitMemoFrom(ctx).Load("k"); !ok || v != 1 {
		t.Fatalf("Load = %v %v, want 1 true", v, ok)
	}
	// A new commit starts empty.
	if _, ok := CommitMemoFrom(WithCommitMemo(ctx)).Load("k"); ok {
		t.Fatal("a fresh memo inherited the previous commit's value")
	}
}
