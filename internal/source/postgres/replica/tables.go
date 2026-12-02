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

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// Querier is the read surface of a pgx pool, connection or transaction.
type Querier = pgq.Querier

// systemTables belong to the replica, not to the stream: BaSyx'
// configuration service writes them when it migrates the replica, and the
// apply must never overwrite them with the primary's rows.
var systemTables = []string{"basyxsystem", "history_guard_config"}

// registryPrefixes are the AAS and submodel registry's tables. The
// environment keeps the registry in the same database, so a submodel delete
// also deletes descriptor rows, but nothing in a repository event is read from
// them. specific_asset_id and its payload and reference tables are
// deliberately not here: the registry shares them with the shells, whose
// specificAssetIds they hold.
var registryPrefixes = []string{"aas_descriptor", "submodel_descriptor", "company_descriptor"}

var registryTables = []string{"descriptor", "descriptor_payload"}

// serviceTables hold BaSyx' own service state, not model content: its
// eventing (event_outbox, feed_events), conditional-request revisions,
// asynchronous jobs and uploads, the ReBAC authorization model, and the
// content-addressed binary store with its evidence. They arrived with schema
// v1.1.8 to v1.2.3. No event reads them, some are large (binary_content holds
// file bytes), BaSyx' outbox and feed workers write them in commits of their
// own, and rebac_audit_event refuses updates and deletes by trigger, as the
// history tables do.
//
// file_binary_reference and thumbnail_binary_reference stay published although
// no event reads them either: they reference file_element and
// thumbnail_file_element by foreign key, and the seed's TRUNCATE of the
// published tables refuses a table that an unpublished one references. They
// are small (one row per uploaded file); the rows they point to in
// binary_content stay out, which the replication role's disabled foreign-key
// triggers allow.
var serviceTables = []string{
	"event_outbox", "feed_events", "resource_revision",
	"async_job", "aasx_async_upload",
	"binary_content", "binary_evidence_receipt", "binary_reference_evidence_artifacts",
}

var servicePrefixes = []string{"rebac_", "mutation_evidence_"}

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
		slices.Contains(serviceTables, table),
		strings.HasPrefix(table, ownTablePrefix),
		strings.HasPrefix(table, "history_"),
		strings.HasSuffix(table, "_history"),
		strings.HasSuffix(table, "_history_payload"):
		return true
	}
	for _, p := range slices.Concat(registryPrefixes, servicePrefixes) {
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
