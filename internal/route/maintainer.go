package route

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// ErrStreamEnded is returned by Maintainer.Run when the source's change
// stream terminates without the context being cancelled. The caller should
// treat this as a crash and restart the maintainer, which rescans and
// rebuilds the index (in-process stream resumption is deferred).
var ErrStreamEnded = errors.New("route: source stream ended")

// MaintainerConfig wires the collaborators of a Maintainer. All fields except
// Logger are required.
type MaintainerConfig struct {
	// Scanner discovers the initial BasicEventElement set and the stream
	// position to continue from. Its resume token must be a []byte in the
	// Source's checkpoint format (see scanner.ResumeToken).
	Scanner scanner.BasicEventElementScanner
	// Source delivers the change stream that keeps the index current.
	Source mirror.SourceAdapter
	// Store persists the latest processed stream position across restarts,
	// e.g. a checkpoint/file.Store.
	Store mirror.CheckpointStore
	// Index is the routing table to build and maintain.
	Index *Index
	// Applied, when set, is advanced with every consumed stream item's
	// CommitID (after Index.Apply, before the checkpoint Store call) — the
	// happens-before signal a BasicEventElementRouter.Barrier waits on to
	// close the Maintainer/Pipeline race (issue #178). It is advanced
	// unconditionally, including for items whose Event is nil, so a quiet
	// period of unrelated changes never stalls a waiter on some other
	// submodel. nil disables the barrier: no behavior change.
	Applied *Watermark
	// Logger defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Maintainer builds the BasicEventElement Index at startup and keeps it
// current from the change stream:
//
//  1. Scan the database → initial registrations + pre-scan stream position.
//  2. Build the index from the scan result.
//  3. Open the change stream from the persisted position (previous run) when
//     one exists, otherwise from the scan position — never from "now", so no
//     change is lost between scan and stream.
//  4. Signal readiness, then apply every stream event to the index and
//     persist its checkpoint.
//
// The index is always rebuilt by a fresh scan; the persisted checkpoint only
// widens the replay window back to before the downtime. Replayed events
// overlap with the scan result, which is harmless: index updates are
// idempotent full-document upserts.
type Maintainer struct {
	cfg   MaintainerConfig
	ready chan struct{}
}

// NewMaintainer validates cfg and returns a Maintainer. Run must be called
// (at most once) to start it.
func NewMaintainer(cfg MaintainerConfig) (*Maintainer, error) {
	if cfg.Scanner == nil {
		return nil, errors.New("route: MaintainerConfig.Scanner is required")
	}
	if cfg.Source == nil {
		return nil, errors.New("route: MaintainerConfig.Source is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("route: MaintainerConfig.Store is required")
	}
	if cfg.Index == nil {
		return nil, errors.New("route: MaintainerConfig.Index is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Maintainer{cfg: cfg, ready: make(chan struct{})}, nil
}

// Ready is closed once the index is built from the scan and the change
// stream is open — from then on lookups reflect at least the scanned state.
func (m *Maintainer) Ready() <-chan struct{} { return m.ready }

// Run executes the scan-then-stream sequence and blocks until ctx is
// cancelled (returns ctx.Err()) or the maintainer fails. It never returns
// nil: a closed stream without cancellation yields ErrStreamEnded so the
// caller restarts and rescans.
func (m *Maintainer) Run(ctx context.Context) error {
	log := m.cfg.Logger

	elems, tok, err := m.cfg.Scanner.Scan(ctx)
	if err != nil {
		return fmt.Errorf("route: scan: %w", err)
	}
	scanCP, err := checkpointFromToken(tok)
	if err != nil {
		return err
	}
	m.cfg.Index.ReplaceAll(elems)
	log.Info("route: index built from scan",
		"source", m.cfg.Source.Name(),
		"registrations", m.cfg.Index.Size(),
	)

	// Seed the Applied watermark with the position the scan itself already
	// reflects (issue #178): without this, a Pipeline event whose commit
	// predates the scan would block until the Maintainer's own stream
	// replays that exact commit, which it never will on a quiet collection
	// — the just-built index already accounts for it. A scanner that cannot
	// report a seed (scanner.CommitIDCapturer unimplemented, or "" result)
	// leaves the watermark unseeded — the barrier then only relies on the
	// stream loop below, same as before this seeding existed.
	if m.cfg.Applied != nil {
		if capturer, ok := m.cfg.Scanner.(scanner.CommitIDCapturer); ok {
			if seed := capturer.LastScanCommitID(); seed != "" {
				m.cfg.Applied.Advance(seed)
			}
		}
	}

	persisted, err := m.cfg.Store.Load(ctx)
	if err != nil {
		return fmt.Errorf("route: load checkpoint: %w", err)
	}

	from := persisted
	if len(from) == 0 {
		from = scanCP
	}
	items, err := m.cfg.Source.Start(ctx, from)
	if err != nil && len(persisted) > 0 {
		// The persisted token was rejected (e.g. it aged out of the oplog).
		// The scan position is always valid and the index was just rebuilt
		// from that very scan, so falling back loses nothing.
		log.Warn("route: persisted checkpoint rejected, falling back to scan position",
			"source", m.cfg.Source.Name(),
			"error", err,
		)
		items, err = m.cfg.Source.Start(ctx, scanCP)
	}
	if err != nil {
		return fmt.Errorf("route: open change stream: %w", err)
	}

	close(m.ready)

	// Same contract as mirror.Run: a source that keeps state which must not run
	// ahead of the resume point is told when a checkpoint became durable. This
	// loop is a second driver of the very adapters that need it, so leaving the
	// hook out here would leave that state — and the source's log — pinned
	// forever.
	cc, _ := m.cfg.Source.(mirror.CheckpointConfirmer)

	for item := range items {
		if item.Event == nil {
			log.Warn("route: stream item with nil event, skipping")
			if m.cfg.Applied != nil {
				m.cfg.Applied.Advance(item.CommitID)
			}
			continue
		}
		m.cfg.Index.Apply(item.Event)
		if m.cfg.Applied != nil {
			m.cfg.Applied.Advance(item.CommitID)
		}
		if err := m.cfg.Store.Store(ctx, item.Checkpoint); err != nil {
			return fmt.Errorf("route: store checkpoint: %w", err)
		}
		if cc != nil {
			cc.ConfirmCheckpoint(item.Checkpoint)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrStreamEnded
}

// checkpointFromToken converts a scanner resume token into the source's
// checkpoint format. Only []byte-shaped tokens are accepted: silently falling
// back to a live tail would lose every change that arrived during the scan.
func checkpointFromToken(tok scanner.ResumeToken) (mirror.Checkpoint, error) {
	switch t := tok.(type) {
	case mirror.Checkpoint:
		if len(t) > 0 {
			return t, nil
		}
	case []byte:
		if len(t) > 0 {
			return mirror.Checkpoint(t), nil
		}
	}
	return nil, fmt.Errorf("route: scan resume token is %T, need non-empty []byte in the source's checkpoint format", tok)
}
