// Package replica maintains a log-fed copy of BaSyx Go's database and builds
// every PostgreSQL event from it.
//
// The adapter used to build an event's content by reading the primary at
// processing time. A lagging adapter then publishes the state of now, not the
// state of the commit: a PUT rename that re-creates children publishes the
// current values, and a submodel delete leaves nothing to read at all. The
// replica fixes that by construction. Every WAL change is applied generically,
// in commit order, to a database with BaSyx' own schema; the events of commit C
// are reconstructed inside the very transaction that moves the replica to C,
// and written to an outbox in it. So an event's content and identity come from
// the log, never from a read-back of the primary.
package replica

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Querier is the read surface both a pgx pool and a pgx transaction offer.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// systemTables belong to the replica, not to the stream: BaSyx'
// configuration service writes them when it migrates the replica, and the
// apply must never overwrite them with the primary's rows.
var systemTables = []string{"basyxsystem", "history_guard_config"}

// registryPrefixes are the AAS and submodel registry's tables. The
// environment keeps the registry in the same database, so a submodel delete
// also deletes descriptor rows, but nothing in a repository event is read from
// them. specific_asset_id is deliberately not here: it is shared with
// asset_information and carries a shell's specificAssetIds.
var registryPrefixes = []string{"aas_descriptor", "submodel_descriptor", "company_descriptor"}

var registryTables = []string{"descriptor", "descriptor_payload"}

// ownTablePrefix marks the replica's own bookkeeping (outbox, progress, seed
// state); those tables exist only in the replica.
const ownTablePrefix = "adapter_"

// Excluded reports whether a table of BaSyx' schema stays out of the
// publication and the apply.
//
// History tables are out because history mode is off and BaSyx guards them
// with prevent_update_delete triggers; applying a delete there would be
// refused even if the triggers were bypassed by the replication role.
func Excluded(table string) bool {
	switch {
	case slices.Contains(systemTables, table),
		slices.Contains(registryTables, table),
		strings.HasPrefix(table, ownTablePrefix),
		strings.HasPrefix(table, "history_"),
		strings.HasSuffix(table, "_history"),
		strings.HasSuffix(table, "_history_payload"):
		return true
	}
	for _, p := range registryPrefixes {
		if strings.HasPrefix(table, p) {
			return true
		}
	}
	return false
}

// PublishedTables lists the ordinary tables of q's public schema that the
// replica carries: BaSyx' schema as the configuration service created it,
// minus the excluded ones, sorted.
//
// Deriving the set from the schema instead of a hand-maintained list is what
// makes the apply generic: a table BaSyx adds in a patch is published and
// copied without an adapter change, and the schema-version guard decides
// whether that patch is one the reconstruction has been checked against.
func PublishedTables(ctx context.Context, q Querier) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT c.relname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("replica: list tables: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("replica: list tables: %w", err)
	}
	out := names[:0]
	for _, n := range names {
		if !Excluded(n) {
			out = append(out, n)
		}
	}
	return out, nil
}
