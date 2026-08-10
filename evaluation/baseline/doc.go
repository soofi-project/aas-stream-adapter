// Package baseline implements the dual-write baseline service for
// PostgreSQL / BaSyx Go, used as a comparison point against the
// adapter/bridge in the paper evaluation.
//
// Only PostgreSQL needs one. On MongoDB the baseline already exists as
// shipped software: BaSyx Java's Kafka and MQTT repository features publish
// from inside the request path, writing the element, reading it back, and
// publishing what the read returned — with nothing spanning the write and the
// publish. Measuring against that is stronger than measuring against a
// baseline of one's own construction, so the MongoDB comparison is a
// measurement harness rather than a service; see ../ordering/. BaSyx Go ships
// no event mechanism at all, which leaves nothing to measure against and is
// why this package exists.
package baseline
