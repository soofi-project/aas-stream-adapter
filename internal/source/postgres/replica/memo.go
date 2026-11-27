package replica

import "context"

// CommitMemo holds what one commit's derivations have already read from the
// replica after the apply, so streams deriving the same commit share it: the
// bridge's maintainer stream and, in the observable perspective, the submodel
// stream both need the whole submodel as the commit left it, and it is
// reconstructed once instead of twice.
//
// The engine installs a fresh memo around the Derive calls of one commit
// only, after the apply (processCommit). A memo therefore never spans two
// commits, and never sees a read of the state before the commit (Resolve), so
// whatever it holds is the state of exactly this commit. Derivations run one
// after another on the engine's goroutine, so it needs no lock.
//
// A nil *CommitMemo is valid and remembers nothing.
type CommitMemo struct {
	m map[any]any
}

type commitMemoKey struct{}

// WithCommitMemo returns ctx carrying a new, empty memo. The engine calls it
// once per commit after the apply; tests of a Deriver call it to stand in for
// the engine.
func WithCommitMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, commitMemoKey{}, &CommitMemo{m: map[any]any{}})
}

// CommitMemoFrom returns the memo of the commit being derived, or nil outside
// the engine's Derive phase.
func CommitMemoFrom(ctx context.Context) *CommitMemo {
	m, _ := ctx.Value(commitMemoKey{}).(*CommitMemo)
	return m
}

// Load returns the value stored under key.
func (c *CommitMemo) Load(key any) (any, bool) {
	if c == nil {
		return nil, false
	}
	v, ok := c.m[key]
	return v, ok
}

// Store remembers v under key for the rest of the commit.
func (c *CommitMemo) Store(key, v any) {
	if c == nil {
		return
	}
	c.m[key] = v
}
