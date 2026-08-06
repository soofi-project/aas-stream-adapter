package dataset

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sync"
	"testing"
)

// recordingSeeder records what was created, in a mutex so it is safe under
// the seeding workers.
type recordingSeeder struct {
	mu        sync.Mutex
	shells    []string
	submodels []string
	// failOn makes CreateSubmodel fail for that submodel id.
	failOn string
}

var errSeed = errors.New("seed failed")

func (s *recordingSeeder) CreateShell(shell any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shells = append(s.shells, shell.(map[string]any)["id"].(string))
	return nil
}

func (s *recordingSeeder) CreateSubmodel(submodel any) error {
	id := submodel.(map[string]any)["id"].(string)
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == s.failOn {
		return errSeed
	}
	s.submodels = append(s.submodels, id)
	return nil
}

func TestSeedCreatesEveryShellAndSubmodel(t *testing.T) {
	p := DefaultParams(5, 21)
	s := &recordingSeeder{}

	stats, err := Seed(context.Background(), s, p, 3)
	if err != nil {
		t.Fatalf("Seed: %v", err)
	}

	wantSubmodels := p.Shells * p.SubmodelsPerShell
	if stats.Shells != p.Shells || stats.Submodels != wantSubmodels {
		t.Errorf("stats = %+v, want {Shells:%d Submodels:%d}", stats, p.Shells, wantSubmodels)
	}
	if len(s.shells) != p.Shells || len(s.submodels) != wantSubmodels {
		t.Errorf("created %d shells / %d submodels, want %d / %d",
			len(s.shells), len(s.submodels), p.Shells, wantSubmodels)
	}
	seen := map[string]bool{}
	for _, id := range s.shells {
		if seen[id] {
			t.Errorf("shell %q created twice", id)
		}
		seen[id] = true
	}
}

// TestSeedIsIndependentOfWorkerCount checks the payload bytes, not just the
// id set: the claim in the package doc is that a given seed produces
// byte-identical output regardless of worker count, and comparing ids alone
// would pass even if the generated values differed.
func TestSeedIsIndependentOfWorkerCount(t *testing.T) {
	p := DefaultParams(6, 77)
	payloads := make([]map[string]string, 0, 2)
	for _, workers := range []int{1, 4} {
		s := &payloadSeeder{byID: map[string]string{}}
		if _, err := Seed(context.Background(), s, p, workers); err != nil {
			t.Fatalf("workers=%d: Seed: %v", workers, err)
		}
		payloads = append(payloads, s.byID)
	}
	if len(payloads[0]) != len(payloads[1]) {
		t.Fatalf("worker counts produced %d vs %d entities", len(payloads[0]), len(payloads[1]))
	}
	for id, body := range payloads[0] {
		other, ok := payloads[1][id]
		if !ok {
			t.Errorf("id %q missing when seeded with 4 workers", id)
			continue
		}
		if other != body {
			t.Errorf("id %q: payload differs between worker counts\n 1 worker:  %s\n 4 workers: %s", id, body, other)
		}
	}
}

// payloadSeeder records the serialised body of every entity, keyed by id.
type payloadSeeder struct {
	mu   sync.Mutex
	byID map[string]string
}

func (s *payloadSeeder) record(entity any) error {
	m := entity.(map[string]any)
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID[m["id"].(string)] = string(body)
	return nil
}

func (s *payloadSeeder) CreateShell(shell any) error       { return s.record(shell) }
func (s *payloadSeeder) CreateSubmodel(submodel any) error { return s.record(submodel) }

func TestSeedReturnsTheFirstError(t *testing.T) {
	p := DefaultParams(4, 3)
	s := &recordingSeeder{failOn: p.SubmodelID(0, 0)}

	_, err := Seed(context.Background(), s, p, 1)
	if !errors.Is(err, errSeed) {
		t.Fatalf("Seed error = %v, want %v", err, errSeed)
	}
}

func TestSeedHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := Seed(ctx, &recordingSeeder{}, DefaultParams(1000, 1), 2)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Seed error = %v, want context.Canceled", err)
	}
}

// flakySeeder fails the first n calls of each kind with err, then succeeds.
type flakySeeder struct {
	mu             sync.Mutex
	failuresLeft   int
	err            error
	shells, submds int
}

func (s *flakySeeder) fail() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failuresLeft > 0 {
		s.failuresLeft--
		return true
	}
	return false
}

func (s *flakySeeder) CreateShell(any) error {
	if s.fail() {
		return s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.shells++
	return nil
}

func (s *flakySeeder) CreateSubmodel(any) error {
	if s.fail() {
		return s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submds++
	return nil
}

// TestSeedRetriesTransientTransportErrors pins the failure that aborted the
// first 40k seeding run at 4,053 shells: BaSyx logged nothing at all, because
// Tomcat had recycled a keep-alive connection and Go's transport will not
// replay a POST onto a fresh one. createOrUpsert is idempotent (409 falls back
// to PUT), so retrying is safe — and required, or a run of this length cannot
// finish.
func TestSeedRetriesTransientTransportErrors(t *testing.T) {
	p := DefaultParams(2, 5)
	s := &flakySeeder{failuresLeft: 3, err: fmt.Errorf("matrix: POST /submodels: %w",
		&url.Error{Op: "Post", URL: "http://localhost:8081/submodels", Err: io.EOF})}

	stats, err := Seed(context.Background(), s, p, 1)
	if err != nil {
		t.Fatalf("Seed aborted on a transient transport error: %v", err)
	}
	want := p.Shells * p.SubmodelsPerShell
	if stats.Submodels != want || stats.Shells != p.Shells {
		t.Errorf("stats = %+v, want {Shells:%d Submodels:%d}", stats, p.Shells, want)
	}
}

func TestSeedGivesUpOnPersistentTransportErrors(t *testing.T) {
	s := &flakySeeder{failuresLeft: 1 << 30, err: &url.Error{Op: "Post", Err: io.EOF}}
	if _, err := Seed(context.Background(), s, DefaultParams(1, 1), 1); err == nil {
		t.Fatal("Seed retried forever instead of giving up")
	}
}

// TestSeedDoesNotRetryApplicationErrors keeps the retry narrow: a 400 from
// BaSyx means the payload is wrong and will stay wrong, so retrying it only
// hides the defect.
func TestSeedDoesNotRetryApplicationErrors(t *testing.T) {
	s := &flakySeeder{failuresLeft: 1, err: errors.New("matrix: POST /submodels: status 400: bad request")}
	if _, err := Seed(context.Background(), s, DefaultParams(1, 1), 1); err == nil {
		t.Fatal("Seed retried an application-level error")
	}
}

func TestSeedRejectsInvalidParams(t *testing.T) {
	if _, err := Seed(context.Background(), &recordingSeeder{}, Params{Shells: 0}, 1); err == nil {
		t.Fatal("Seed accepted Shells=0")
	}
}

func TestSeedCreatesSubmodelsBeforeTheirShell(t *testing.T) {
	// With one worker the recorded order is the creation order, so a shell
	// may only appear after all of its submodels.
	p := DefaultParams(2, 9)
	s := &orderedSeeder{}
	if _, err := Seed(context.Background(), s, p, 1); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	created := map[string]bool{}
	for _, ev := range s.events {
		if ev.kind == "shell" {
			for smIdx := range p.SubmodelsPerShell {
				id := p.SubmodelID(shellIndexOf(t, p, ev.id), smIdx)
				if !created[id] {
					t.Errorf("shell %q created before its submodel %q", ev.id, id)
				}
			}
		}
		created[ev.id] = true
	}
}

func shellIndexOf(t *testing.T, p Params, shellID string) int {
	t.Helper()
	for i := range p.Shells {
		if p.ShellID(i) == shellID {
			return i
		}
	}
	t.Fatalf("unknown shell id %q", shellID)
	return -1
}

type orderedSeeder struct {
	events []struct{ kind, id string }
}

func (s *orderedSeeder) CreateShell(shell any) error {
	s.events = append(s.events, struct{ kind, id string }{"shell", shell.(map[string]any)["id"].(string)})
	return nil
}

func (s *orderedSeeder) CreateSubmodel(submodel any) error {
	s.events = append(s.events, struct{ kind, id string }{"submodel", submodel.(map[string]any)["id"].(string)})
	return nil
}

// TestIsTransientCoversWinsockErrors pins that the Windows socket errors are
// matched. syscall.ECONNRESET is 536870935 on Windows and never equals the
// 10054 the socket layer returns, so matching only the portable name left the
// predicate dead on the machine the benchmark runs on.
func TestIsTransientCoversWinsockErrors(t *testing.T) {
	for name, err := range map[string]error{
		"WSAECONNRESET":  wsaeConnReset,
		"WSAECONNABORT":  wsaeConnAbort,
		"WSAEADDRINUSE":  wsaeAddrInUse,
		"EOF":            io.EOF,
		"unexpected EOF": io.ErrUnexpectedEOF,
		"wrapped EOF":    fmt.Errorf("matrix: POST /submodels: %w", io.EOF),
	} {
		if !isTransient(err) {
			t.Errorf("%s: isTransient = false, want true", name)
		}
	}
}

func TestIsTransientRejectsApplicationErrors(t *testing.T) {
	for name, err := range map[string]error{
		"status 400": errors.New("matrix: POST /submodels: status 400: bad request"),
		"nil-ish":    errors.New("some other failure"),
	} {
		if isTransient(err) {
			t.Errorf("%s: isTransient = true, want false", name)
		}
	}
}
