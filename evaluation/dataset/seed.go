package dataset

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Seeder is the slice of matrix.BasyxAPI the seeding needs. Both create
// methods are idempotent — createOrUpsert falls back to PUT on 409 — so a
// re-run over a partially seeded repository converges rather than failing.
type Seeder interface {
	CreateShell(shell any) error
	CreateSubmodel(submodel any) error
}

// DefaultWorkers is the seeding concurrency used when Seed is called with
// workers <= 0.
const DefaultWorkers = 8

// Stats reports what a seeding run created.
type Stats struct {
	Shells    int
	Submodels int
}

// Seed generates p's dataset and creates it over api using the given number
// of worker goroutines. Submodels are created before their shell, so a shell
// never advertises a reference to something that does not exist yet.
//
// The first error aborts the run: a partially seeded repository makes the
// measurement meaningless, so failing loudly beats a silently short dataset.
// ctx cancellation is honoured between bundles.
func Seed(parent context.Context, api Seeder, p Params, workers int) (Stats, error) {
	p = p.Normalize()
	if err := p.Validate(); err != nil {
		return Stats{}, err
	}
	if workers <= 0 {
		workers = DefaultWorkers
	}
	if workers > p.Shells {
		workers = p.Shells
	}

	var (
		shells    atomic.Int64
		submodels atomic.Int64
		errOnce   sync.Once
		firstErr  error
	)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	fail := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	indices := make(chan int)
	go func() {
		defer close(indices)
		for i := range p.Shells {
			select {
			case indices <- i:
			case <-ctx.Done():
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for shellIdx := range indices {
				if ctx.Err() != nil {
					return
				}
				bundle := GenerateBundle(p, shellIdx)
				for _, sm := range bundle.Submodels {
					if err := api.CreateSubmodel(sm); err != nil {
						fail(fmt.Errorf("dataset: seed submodel %v: %w", sm["id"], err))
						return
					}
					submodels.Add(1)
				}
				if err := api.CreateShell(bundle.Shell); err != nil {
					fail(fmt.Errorf("dataset: seed shell %v: %w", bundle.Shell["id"], err))
					return
				}
				shells.Add(1)
			}
		}()
	}
	wg.Wait()

	stats := Stats{Shells: int(shells.Load()), Submodels: int(submodels.Load())}
	if firstErr != nil {
		return stats, firstErr
	}
	// ctx is cancelled by fail and by the deferred cancel, so it cannot
	// distinguish "aborted by the caller" — ask the parent instead.
	if err := parent.Err(); err != nil {
		return stats, fmt.Errorf("dataset: seeding: %w", err)
	}
	return stats, nil
}
