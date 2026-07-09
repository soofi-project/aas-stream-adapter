package basyx

import (
	"errors"
	"fmt"
	"net/http"
)

// ErrSkip marks an event that cannot be mapped to a BaSyx operation (unknown
// change-type semanticId, unroutable ObservableReference, create/update
// without a payload). The Applier logs and drops such events instead of
// failing, so a poison event cannot wedge the at-least-once pipeline.
var ErrSkip = errors.New("basyx: event not mappable to an apply operation")

// Sentinels matched by StatusError via errors.Is. Apply hooks these for its
// idempotent replay handling (#81): a conflicting POST becomes a PUT upsert,
// deletes of already-absent resources succeed, and updates of gone targets
// are dropped. Ops without a ChangeKind surface them as permanent errors.
var (
	// ErrConflict matches a 409 response (e.g. POST of an existing resource).
	ErrConflict = errors.New("basyx: resource already exists")
	// ErrNotFound matches a 404 response (e.g. DELETE of an absent resource).
	ErrNotFound = errors.New("basyx: resource not found")
)

// StatusError is a non-2xx BaSyx response that ends an Apply. Body carries the
// beginning of the response body (capped) for diagnostics.
type StatusError struct {
	Method string
	Path   string
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("basyx: %s %s: status %d: %s", e.Method, e.Path, e.Status, e.Body)
}

// Is maps well-known statuses to their sentinel errors so callers can write
// errors.Is(err, ErrConflict) without unwrapping to *StatusError.
func (e *StatusError) Is(target error) bool {
	switch target {
	case ErrConflict:
		return e.Status == http.StatusConflict
	case ErrNotFound:
		return e.Status == http.StatusNotFound
	}
	return false
}
