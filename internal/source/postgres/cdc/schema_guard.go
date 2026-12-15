package cdc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// The adapter reads BaSyx Go's fully normalised schema directly: it decodes
// pgoutput tuples of `submodel`, `submodel_element`, `property_element` and
// their siblings, and resolves identity by joining those tables. That is a
// coupling to a schema this project does not own, and BaSyx Go migrates it.
//
// The coupling fails silently. A renamed column arrives as a tuple the decoder
// simply does not find its field in; a moved detail row arrives as a change on
// a table the publication does not carry. Neither raises an error — both yield
// an adapter that connects cleanly, streams happily and emits nothing, or emits
// events with a field quietly missing. That is the same failure mode as the
// transactional outbox's, and it is the one a consumer cannot detect either.
//
// So the version is checked at startup, where it can still be loud.
const (
	// schemaVersionTable is BaSyx Go's own marker, one row, written by
	// basyx-config-go at startup. Despite the name it is a table in the public
	// schema, not a schema of its own.
	schemaVersionTable = "basyxsystem"
	// schemaStateClean is the only state a migration leaves behind when it
	// finished. Anything else means the schema is mid-migration and its shape
	// is not the shape either version describes.
	schemaStateClean = "clean"
)

// SupportedSchemaVersions are the BaSyx Go schema versions the mapping in
// internal/source/postgres has been verified against.
//
// One adapter build supports exactly one BaSyx Go release. Event content —
// a submodel, an element with its subtree, a shell — is read by BaSyx Go's
// own read path, embedded from that release (third_party/basyx-go-components,
// VERSION names the tag). That read path is written against its release's
// schema, so it is correct for that schema version only, and the guard
// refuses every other. Supporting another release means re-embedding it
// (scripts/vendor-basyx.sh) and verifying the decoder, the replica's apply
// and the REST parity tests against it, then replacing the version here.
//
// v1.2.4 is BaSyx Go 1.1.6 (patch 1_2_4 only). It drops the nine typed
// temporal columns of property_element and range_element (value_time,
// value_date, value_datetime, min_/max_ likewise) after backfilling their
// values into value_text, min_text and max_text, where 1.1.6 keeps xs:date,
// xs:time and xs:dateTime verbatim. The decoder maps tuple columns by name,
// and the apply writes the columns a tuple carries.
//
// A schema migration is DDL and does not reach the replica through the log,
// while the rows a patch backfills do, and a column added with a volatile
// default (auth_uuid) gets different values on each side. After a BaSyx Go
// upgrade the adapter is therefore stopped before the upgrade, replaced by the
// build for the new release, and the replica is re-seeded
// (SOURCE_REPLICA_RESEED=1) rather than migrated in place and resumed
// (docs/postgresql.md, "Upgrading BaSyx Go").
var SupportedSchemaVersions = []string{"v1.2.4"}

// ErrUnsupportedSchema is returned when the database's schema version is not
// one the mapping was verified against.
var ErrUnsupportedSchema = errors.New("cdc: unsupported BaSyx Go schema version")

// VerifySchemaVersion reads the database's schema marker and refuses to start
// against a version the mapping does not claim.
//
// Failing closed rather than warning: a warning on a startup path that then
// proceeds produces an adapter that runs for weeks and emits subtly wrong
// events, which is strictly worse than one that does not start. An operator who
// has verified a new version adds it to SupportedSchemaVersions.
//
// A *missing* marker is refused too. The replica has to be migrated by BaSyx'
// configuration service at the primary's version, and that service writes the
// marker; a primary without one could never match its replica. Refusing here,
// before anything alters the primary (REPLICA IDENTITY FULL), keeps the
// refusal free of side effects.
func (s *WalStreamer) VerifySchemaVersion(ctx context.Context) error {
	version, state, err := ReadSchemaVersion(ctx, s.queryPool)
	if err != nil {
		return err
	}
	if err := checkSchemaVersion(version, state); err != nil {
		return err
	}
	s.log.Info("cdc: BaSyx Go schema version verified", "version", version, "state", state)
	return nil
}

// checkSchemaVersion is the decision of VerifySchemaVersion on the marker's
// version and state ("" for a missing marker).
func checkSchemaVersion(version, state string) error {
	if version == "" {
		return fmt.Errorf("%w: the database has no %s marker, so the mapping's assumptions about "+
			"table and column names cannot be checked. Run BaSyx' configuration service "+
			"(basyxconfigurationservice-go) against it first",
			ErrUnsupportedSchema, schemaVersionTable)
	}
	if state != schemaStateClean {
		return fmt.Errorf("%w: %s reports state %q, not %q — the schema is mid-migration, "+
			"so its shape is neither the old version's nor the new one's",
			ErrUnsupportedSchema, schemaVersionTable, state, schemaStateClean)
	}
	if !slices.Contains(SupportedSchemaVersions, version) {
		return fmt.Errorf("%w: the database is at %q, the mapping is verified against %s. "+
			"The adapter decodes BaSyx Go's normalised tables directly, and a schema change "+
			"surfaces as events that silently stop or lose a field rather than as an error — "+
			"so it refuses to start. Verify the mapping against %q and add it to "+
			"cdc.SupportedSchemaVersions",
			ErrUnsupportedSchema, version, strings.Join(SupportedSchemaVersions, ", "), version)
	}
	return nil
}

// RowQuerier is the single-row read both a pgx pool and a pgx transaction
// offer.
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ReadSchemaVersion returns the marker's version and state, or empty strings if
// the table does not exist or holds no row. It is exported for the replica,
// whose schema must be at the primary's version.
func ReadSchemaVersion(ctx context.Context, q RowQuerier) (version, state string, err error) {
	var exists bool
	if err := q.QueryRow(ctx,
		`SELECT EXISTS (
		     SELECT 1 FROM information_schema.tables
		     WHERE table_schema = 'public' AND table_name = $1
		 )`, schemaVersionTable).Scan(&exists); err != nil {
		return "", "", fmt.Errorf("cdc: look for the schema-version marker: %w", err)
	}
	if !exists {
		return "", "", nil
	}

	// Highest identifier, not "the row": the table is append-friendly and a
	// migration that inserted rather than updated would leave the old version
	// behind. Reading an arbitrary row would then pass the guard on a database
	// that has since moved on.
	err = q.QueryRow(ctx,
		`SELECT schema_version, state FROM `+schemaVersionTable+` ORDER BY identifier DESC LIMIT 1`).
		Scan(&version, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("cdc: read the schema-version marker: %w", err)
	}
	return version, state, nil
}
