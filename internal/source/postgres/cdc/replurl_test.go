package cdc_test

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// PostgreSQL's replication protocol and its ordinary query protocol are
// mutually exclusive on one connection: a DSN with replication=database
// answers IDENTIFY_SYSTEM but rejects extended query protocol, and a DSN
// without it does the reverse. So a single configured URI (SOURCE_URI) can
// only serve as the query DSN, and the replication DSN has to be derived
// from it.
func TestReplicationURI(t *testing.T) {
	tests := []struct {
		name string
		uri  string
		want string
	}{
		{
			name: "appends to a URI that already has query params",
			uri:  "postgres://u:p@host:5432/db?sslmode=disable",
			want: "postgres://u:p@host:5432/db?sslmode=disable&replication=database",
		},
		{
			name: "starts the query string when there is none",
			uri:  "postgres://u:p@host:5432/db",
			want: "postgres://u:p@host:5432/db?replication=database",
		},
		{
			name: "leaves an explicit replication setting alone",
			uri:  "postgres://u:p@host:5432/db?replication=database",
			want: "postgres://u:p@host:5432/db?replication=database",
		},
		{
			name: "does not override a non-default replication value",
			uri:  "postgres://u:p@host:5432/db?replication=true",
			want: "postgres://u:p@host:5432/db?replication=true",
		},
		{
			name: "handles the keyword/value DSN form",
			uri:  "host=localhost port=5432 user=u dbname=db",
			want: "host=localhost port=5432 user=u dbname=db replication=database",
		},
		{
			name: "leaves replication alone in the keyword/value form",
			uri:  "host=localhost dbname=db replication=database",
			want: "host=localhost dbname=db replication=database",
		},
		{
			name: "passes an empty URI through untouched",
			uri:  "",
			want: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := cdc.ReplicationURI(tc.uri); got != tc.want {
				t.Errorf("ReplicationURI(%q)\n got %q\nwant %q", tc.uri, got, tc.want)
			}
		})
	}
}
