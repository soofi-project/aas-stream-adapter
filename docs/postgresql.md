# PostgreSQL source (BaSyx Go)

The PostgreSQL source observes BaSyx Go through logical replication. BaSyx Go
stores AAS and submodels in a normalised relational schema (one table per
submodel element type), so a row change in the log is not yet an AAS event. The
source applies every commit to a **replica database** and reconstructs the
changed shells, submodels and elements from it, using BaSyx Go's own read path.
Each changed row of a commit is mapped to the element it belongs to, and only
that element is read: a value change of a property nested deep in a large
collection reads the property, not the collection. Rows that a write rewrites
without changing their content (a container PUT re-inserts the container's
attributes, moves its children's positions, or renames the paths below a
renamed element) produce no event of their own. See
[events.md](events.md#granularity) for what each change is reported as.

## Requirements on the primary

- `wal_level=logical`, and enough `max_replication_slots` and
  `max_wal_senders` for one slot per adapter or bridge process. The source
  decodes the log with the built-in `pgoutput` plugin and creates its
  publication and replication slot itself, so the role in `SOURCE_URI` needs
  the `REPLICATION` attribute and the right to create a publication for BaSyx
  Go's tables (PostgreSQL requires ownership of the tables, or superuser).
- The source sets `REPLICA IDENTITY FULL` on BaSyx Go's tables if they do not
  have it yet, so that a delete in the log identifies the deleted row. The
  `ALTER TABLE` takes an `ACCESS EXCLUSIVE` lock once, on the first start;
  later starts check and skip it.
- Set `max_slot_wal_keep_size`. PostgreSQL's default (unlimited) lets a stopped
  adapter's slot pin WAL until the volume is full and the database stops
  accepting writes. With a bound, the slot is invalidated instead, the database
  keeps serving, and the adapter refuses to start until it is re-seeded
  (`SOURCE_REPLICA_RESEED=1`). Size it against the write rate and the longest
  adapter outage that should still be recoverable.

## Replica database

`SOURCE_REPLICA_URI` names the replica. The source applies every commit to it in
commit order and reads each commit's events from it inside the transaction that
applies the commit, so an event carries the state of its commit rather than the
primary's state by the time the adapter processes it.

- **One database per process**, never the primary (the seed empties it). A
  process holds its replica exclusively through a session-level advisory lock; a
  second process is refused at start, `SOURCE_REPLICA_RESEED` included. If the
  lock is lost, the process stops.
- **Same schema version as the primary.** Migrate the replica with BaSyx Go's
  configuration service of the primary's version; the adapter refuses a
  mismatch.
- **Privileges.** The replica's role needs ownership of the replica's tables and
  `GRANT SET ON PARAMETER session_replication_role TO <role>` (PostgreSQL 15+),
  or superuser.
- **Connection.** Connect directly or through a session-mode pooler, never a
  transaction-mode one: the advisory lock, the replication role and the startup
  checks are per connection.
- **First start.** The source seeds the replica from an exported snapshot of the
  primary (about four minutes and 9 GiB at 40,000 shells) and logs
  `postgres: replica ready`.
- **Re-seeding.** If the replica cannot resume from its slot (slot dropped or
  invalidated, replica lost, restored from an older copy, seeded from another
  cluster), the source refuses to start. `SOURCE_REPLICA_RESEED=1` permits a new
  seed; changes committed between the replica's last position and the new seed
  produce no events.

The Compose stack runs a dedicated replica instance with one database per
process; see [`deploy/compose`](../deploy/compose/README.md).

## Supported BaSyx Go version

The read path is embedded from exactly one BaSyx Go release
(`third_party/basyx-go-components`; its `VERSION` file names the tag and any
patches). An adapter build therefore supports exactly one BaSyx Go version and
refuses every other schema at startup.

| BaSyx Go | Schema   | Notes |
|----------|----------|-------|
| 1.1.6    | `v1.2.4` | Temporal values (`xs:date`, `xs:time`, `xs:dateTime`) are stored verbatim as text and arrive in events unchanged. One local patch: BaSyx Go 1.1.6 drops a BasicEventElement's `messageBroker` on read, in its REST API too; the embedded copy keeps it (`scripts/vendor-basyx/patches/`). |

## Upgrading BaSyx Go

1. Build the adapter for the new release: `scripts/vendor-basyx.sh <tag>`,
   `go mod tidy`, then move `cdc.SupportedSchemaVersions` and re-run the REST
   parity tests. Bump `BASYX_GO_VERSION` in `deploy/compose/.env`, and in the
   Helm chart the image tags `basyx.configurationService.image.tag` and
   `basyx.aasEnvironment.image.tag` (`values-basyx-go.yaml`) and
   `replica.migrate.image.tag` (`values.yaml`).
2. Stop the old adapter **before** BaSyx Go's configuration service migrates the
   primary. A schema migration is DDL and does not reach the replica through the
   log, while the rows a migration rewrites do. An adapter running across the
   upgrade would replay those rows into a replica of the old schema.
3. Upgrade BaSyx Go, then migrate the replica with the new version's
   configuration service.
4. Start the new adapter once with `SOURCE_REPLICA_RESEED=1` to re-seed the
   replica.
