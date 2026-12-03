// Package readapi re-exports BaSyx Go's own read path for the AAS stream
// adapter, which reads event content through it inside the transaction that
// applies a commit to its replica. It is not part of upstream BaSyx Go: the
// adapter's scripts/vendor-basyx.sh writes it into the embedded copy.
package readapi

import (
	"context"
	"database/sql"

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

// New returns a Reader. db only satisfies the constructors: every read goes
// through the *sql.Tx passed to it.
func New(db *sql.DB) (*Reader, error) {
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

func (r *Reader) ctx(ctx context.Context) context.Context { return common.ContextWithConfig(ctx, r.cfg) }

// ReadSubmodel returns the whole submodel, Blob values included.
func (r *Reader) ReadSubmodel(ctx context.Context, tx *sql.Tx, id string) (types.ISubmodel, error) {
	return r.submodels.GetSubmodelByIDInTransaction(r.ctx(ctx), tx, id, "", false, true)
}

// ReadElement returns the element at idShortPath with its subtree, Blob
// values included.
func (r *Reader) ReadElement(ctx context.Context, tx *sql.Tx, submodelID, idShortPath string) (types.ISubmodelElement, error) {
	return smelements.GetSubmodelElementByIDShortOrPathTx(r.ctx(ctx), tx, submodelID, idShortPath, true, "")
}

// ReadShell returns the whole shell.
func (r *Reader) ReadShell(ctx context.Context, tx *sql.Tx, id string) (types.IAssetAdministrationShell, error) {
	return r.shells.GetAssetAdministrationShellByIDInTransaction(r.ctx(ctx), tx, id)
}
