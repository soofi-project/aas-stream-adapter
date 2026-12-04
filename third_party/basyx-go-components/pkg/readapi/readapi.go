// Package readapi re-exports BaSyx Go's own read path for the AAS stream
// adapter, which reads event content through it inside the transaction that
// applies a commit to its replica. It is not part of upstream BaSyx Go: the
// adapter's scripts/vendor-basyx.sh writes it into the embedded copy.
package readapi

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/FriedJannik/aas-go-sdk/types"

	aaspersistence "github.com/eclipse-basyx/basyx-go-components/internal/aasrepository/persistence"
	"github.com/eclipse-basyx/basyx-go-components/internal/common"
	smpersistence "github.com/eclipse-basyx/basyx-go-components/internal/submodelrepository/persistence"
	smelements "github.com/eclipse-basyx/basyx-go-components/internal/submodelrepository/persistence/submodelElements"
)

// Reader reads submodels, submodel elements and shells exactly as BaSyx Go's
// REST API does, from a transaction the caller owns.
type Reader struct {
	submodels *smpersistence.SubmodelDatabase
	shells    *aaspersistence.AssetAdministrationShellDatabase
	cfg       *common.Config
}

// errNoPool is what the Reader's own handle answers: it never connects,
// because every read goes through the caller's transaction.
var errNoPool = errors.New("readapi: reads go through the caller's transaction, never through a pool")

type noConnector struct{}

func (noConnector) Connect(context.Context) (driver.Conn, error) { return nil, errNoPool }
func (noConnector) Driver() driver.Driver                        { return noDriver{} }

type noDriver struct{}

func (noDriver) Open(string) (driver.Conn, error) { return nil, errNoPool }

// New returns a Reader. BaSyx Go's constructors want a pool; they get one
// that never connects, so a read outside a transaction fails loudly instead
// of reading some other state.
func New() (*Reader, error) {
	db := sql.OpenDB(noConnector{})
	sm, err := smpersistence.NewSubmodelDatabaseFromDB(db, nil, "permissive")
	if err != nil {
		return nil, err
	}
	aas, err := aaspersistence.NewAssetAdministrationShellDatabaseFromDB(db, "permissive")
	if err != nil {
		return nil, err
	}
	// ABAC off and no query filter: ShouldEnforceFormula is false, so the
	// reads apply no access rule.
	cfg := &common.Config{}
	cfg.ABAC.Enabled = false
	return &Reader{submodels: sm, shells: aas, cfg: cfg}, nil
}

func (r *Reader) ctx(ctx context.Context) context.Context {
	return common.ContextWithConfig(ctx, r.cfg)
}

// ErrNotFound reports that the submodel, element or shell does not exist in
// the state the transaction reads. BaSyx Go signals that with its own
// "404 Not Found" error; the reads wrap it so a caller can test for it with
// errors.Is.
var ErrNotFound = errors.New("readapi: not found")

func notFound(err error) error {
	if err != nil && common.IsErrNotFound(err) {
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	}
	return err
}

// ReadSubmodel returns the whole submodel, Blob values included.
func (r *Reader) ReadSubmodel(ctx context.Context, tx *sql.Tx, id string) (types.ISubmodel, error) {
	sm, err := r.submodels.GetSubmodelByIDInTransaction(r.ctx(ctx), tx, id, "", false, true)
	return sm, notFound(err)
}

// ReadElement returns the element at idShortPath with its subtree, Blob
// values included.
func (r *Reader) ReadElement(ctx context.Context, tx *sql.Tx, submodelID, idShortPath string) (types.ISubmodelElement, error) {
	el, err := smelements.GetSubmodelElementByIDShortOrPathTx(r.ctx(ctx), tx, submodelID, idShortPath, true, "")
	return el, notFound(err)
}

// ReadShell returns the whole shell.
func (r *Reader) ReadShell(ctx context.Context, tx *sql.Tx, id string) (types.IAssetAdministrationShell, error) {
	sh, err := r.shells.GetAssetAdministrationShellByIDInTransaction(r.ctx(ctx), tx, id)
	return sh, notFound(err)
}
