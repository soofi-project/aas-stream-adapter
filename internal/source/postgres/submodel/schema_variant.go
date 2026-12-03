package submodel

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// temporalStorage is how a BaSyx Go schema stores the xs:date, xs:time and
// xs:dateTime values of Property and Range.
type temporalStorage int

const (
	// temporalTyped: up to schema v1.2.3 (BaSyx Go 1.1.5) the values sit in
	// nine typed columns (value_time, value_date, value_datetime and the
	// min_/max_ counterparts), next to the text columns.
	temporalTyped temporalStorage = iota + 1
	// temporalText: from schema v1.2.4 (BaSyx Go 1.1.6) the values are stored
	// verbatim in value_text, min_text and max_text. Patch 1_2_4 backfills old
	// values into the text columns and drops the nine typed ones.
	temporalText
)

// temporalStorageByVersion maps every schema version in
// cdc.SupportedSchemaVersions to its temporal storage. A version added to the
// guard without an entry here makes the reconstruction fail with an error
// instead of reading the wrong columns (TestEveryGuardedVersionHasATemporalStorage).
var temporalStorageByVersion = map[string]temporalStorage{
	"v1.1.4":  temporalTyped,
	"v1.1.11": temporalTyped,
	"v1.2.3":  temporalTyped,
	"v1.2.4":  temporalText,
}

// ErrUnknownTemporalStorage is returned when the reconstruction cannot tell
// which columns hold temporal values.
var ErrUnknownTemporalStorage = errors.New("submodel: temporal storage of the schema is unknown")

func temporalStorageFor(version string) (temporalStorage, error) {
	if s, ok := temporalStorageByVersion[version]; ok {
		return s, nil
	}
	return 0, fmt.Errorf("%w: schema version %q", ErrUnknownTemporalStorage, version)
}

// propertyTemporalColumns is the select list after value_bool in
// fillPropertyElement: three text expressions, NULL where the schema has no
// typed column. The value is picked by coalescing text, number, boolean and
// these, so on v1.2.4 the temporal value comes from value_text.
func propertyTemporalColumns(s temporalStorage) string {
	if s == temporalTyped {
		return temporalAsText("value_time") + `, ` + temporalAsText("value_date") + `, ` + temporalAsText("value_datetime")
	}
	return `NULL::text, NULL::text, NULL::text`
}

// rangeTemporalColumns is the select list of one Range bound (prefix "min" or
// "max") in fillRangeElement, as propertyTemporalColumns.
func rangeTemporalColumns(s temporalStorage, prefix string) string {
	if s == temporalTyped {
		return temporalAsText(prefix+"_time") + `, ` + temporalAsText(prefix+"_date") + `, ` + temporalAsText(prefix+"_datetime")
	}
	return `NULL::text, NULL::text, NULL::text`
}

type temporalStorageKey struct{}

// withTemporalStorage carries the schema's temporal storage from the
// reconstruction's entry points (dbReader.readElement, dbReader.readSubmodel)
// to the Property and Range readers.
func withTemporalStorage(ctx context.Context, s temporalStorage) context.Context {
	return context.WithValue(ctx, temporalStorageKey{}, s)
}

// temporalStorageFrom fails rather than defaulting: reading the typed columns
// of a v1.2.4 schema is an SQL error, but reading only the text columns of a
// v1.2.3 schema silently drops every temporal value.
func temporalStorageFrom(ctx context.Context) (temporalStorage, error) {
	if s, ok := ctx.Value(temporalStorageKey{}).(temporalStorage); ok {
		return s, nil
	}
	return 0, fmt.Errorf("%w: no storage on the context", ErrUnknownTemporalStorage)
}

// schemaStorage reads the temporal storage once from the schema marker of the
// database the reconstruction reads, the replica or, in live mode, the
// primary. The guard and replica.VerifySchemaMatch have checked that marker
// before the first commit. It caches only a successful read. A BaSyx Go
// upgrade needs a restart with a re-seed anyway (cdc.SupportedSchemaVersions).
type schemaStorage struct {
	mu      sync.Mutex
	storage temporalStorage
}

func (c *schemaStorage) get(ctx context.Context, q pgq.Querier) (temporalStorage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.storage != 0 {
		return c.storage, nil
	}
	version, _, err := cdc.ReadSchemaVersion(ctx, q)
	if err != nil {
		return 0, err
	}
	s, err := temporalStorageFor(version)
	if err != nil {
		return 0, err
	}
	c.storage = s
	return s, nil
}
