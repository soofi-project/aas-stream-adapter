package dataset

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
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

// Retry bounds for transient transport failures. See withRetry for why they
// are needed at all.
const (
	maxAttempts  = 5
	retryBackoff = 100 * time.Millisecond
)

// isTransient reports whether err is a connection-level failure that a retry
// can plausibly clear, as opposed to the server rejecting the request.
//
// The case that matters in practice is a bare io.EOF on a POST. Tomcat
// recycles keep-alive connections (maxKeepAliveRequests, 100 by default), and
// Go's http.Transport will not replay a POST onto a fresh connection — a POST
// is only "replayable" with an Idempotency-Key header, which the AAS API does
// not define. So a POST that races a connection close surfaces as EOF with no
// trace on the server side at all. Over a 40k-shell seeding run that race is
// a certainty, not a possibility.
// Winsock error numbers, matched numerically because the syscall package's
// portable names do not cover them: on Windows syscall.ECONNRESET is 536870935
// and never equals the 10054 the socket layer actually returns, so
// errors.Is(err, syscall.ECONNRESET) is dead code there. The numbers are
// harmless on other platforms — nothing else produces them.
const (
	wsaeConnReset = syscall.Errno(10054)
	wsaeConnAbort = syscall.Errno(10053)
	wsaeAddrInUse = syscall.Errno(10048) // ephemeral port exhaustion
)

func isTransient(err error) bool {
	for _, target := range []error{
		io.EOF, io.ErrUnexpectedEOF,
		syscall.ECONNRESET, syscall.ECONNABORTED,
		wsaeConnReset, wsaeConnAbort, wsaeAddrInUse,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// withRetry runs op, retrying transient transport failures up to maxAttempts.
// Retrying is only sound because the create calls are idempotent — BasyxAPI's
// createOrUpsert falls back to PUT on 409 — so a request that in fact reached
// the server before the connection broke converges rather than duplicating.
// Application-level errors (a 4xx from BaSyx) are returned immediately: they
// will not become true on a second attempt, and retrying them would hide the
// defect.
func withRetry(ctx context.Context, op func() error) error {
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err = op(); err == nil {
			return nil
		}
		if !isTransient(err) {
			return err
		}
		if attempt == maxAttempts {
			break
		}
		select {
		case <-time.After(time.Duration(attempt) * retryBackoff):
		case <-ctx.Done():
			return err
		}
	}
	return fmt.Errorf("after %d attempts: %w", maxAttempts, err)
}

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
					if err := withRetry(ctx, func() error { return api.CreateSubmodel(sm) }); err != nil {
						fail(fmt.Errorf("dataset: seed submodel %v: %w", sm["id"], err))
						return
					}
					submodels.Add(1)
				}
				if err := withRetry(ctx, func() error { return api.CreateShell(bundle.Shell) }); err != nil {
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
