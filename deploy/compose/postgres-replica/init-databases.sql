-- One replica database per process that reads the primary's log. A replica
-- stands at exactly one WAL position, so the three entity adapters and the
-- bridge cannot share one; each owns a database, its slot on the primary is
-- named after it (aas_replica_<entity>, aas_replica_bridge).
CREATE DATABASE replica_aas;
CREATE DATABASE replica_submodel;
CREATE DATABASE replica_conceptdescription;
CREATE DATABASE replica_bridge;
