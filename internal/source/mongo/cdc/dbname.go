package cdc

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

// ResolveDatabaseName determines the MongoDB database a source adapter should
// operate on.
//
// When explicit is non-empty it wins and is returned as-is. Otherwise the
// default database is taken from the connection URI (the path component, e.g.
// "aas-env" in "mongodb://host:27017/aas-env"). This keeps the database name a
// single source of truth — the connection string — instead of duplicating a
// deployment-specific constant across adapters.
//
// It returns an error if the URI cannot be parsed, or if neither an explicit
// name nor a database in the URI is available.
func ResolveDatabaseName(uri, explicit string) (string, error) {
	if explicit != "" {
		return explicit, nil
	}
	cs, err := connstring.Parse(uri)
	if err != nil {
		return "", fmt.Errorf("parse connection URI: %w", err)
	}
	if cs.Database == "" {
		return "", errors.New("no database in connection URI and Config.DatabaseName is empty")
	}
	return cs.Database, nil
}
