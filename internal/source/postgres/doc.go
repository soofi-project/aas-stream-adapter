// Package postgres hosts the BaSyx Go Components / PostgreSQL change-data-
// capture source: PostgreSQL logical replication (pgoutput, consumed via
// pglogrepl) feeds a replica database that only the adapter writes, and every
// event is derived from that replica inside the transaction that applies its
// commit (SOURCE_CONTENT_READ=live, a measurement mode, reads the primary
// instead).
//
// Two findings are load-bearing for the design:
//   - Scope the PUBLICATION to the repository tables, NOT `FOR ALL TABLES`:
//     because the Go env runs with the registry integrated, one repository
//     write also touches descriptor tables in the same transaction, so a
//     `FOR ALL TABLES` publication would double-emit every change.
//   - DELETE records carry only the primary key under `REPLICA IDENTITY
//     default`. For aas/submodel/submodel_element that PK is the surrogate
//     bigint, not the business identifier, so the observed tables run under
//     `REPLICA IDENTITY FULL` (self-describing DELETE tuples) instead of an
//     unbounded surrogate→identifier cache.
//
// # Subpackages
//
//   - postgres/pgsource: assembles one process — slot, replica, engine and
//     one outbox stream per logical source.
//   - postgres/cdc: WAL streaming, pgoutput decoding, transaction grouping
//     and the schema-version guard.
//   - postgres/replica: the log-fed replica — provisioning, seed, apply,
//     the engine and the outbox streams.
//   - postgres/submodel, postgres/aas, postgres/conceptdescription: the
//     per-entity event derivers and reconstruction.
//   - postgres/pgq: the query surface the derivers read through.
//   - postgres/scanner: BasicEventElement discovery for the bridge.
package postgres
