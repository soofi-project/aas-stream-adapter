package cdc

import (
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPinValueText(t *testing.T) {
	cfg, err := pgconn.ParseConfig("postgres://u@h/db?replication=database")
	if err != nil {
		t.Fatal(err)
	}
	pinValueText(cfg)
	for k, want := range map[string]string{"datestyle": "ISO", "intervalstyle": "postgres", "extra_float_digits": "3", "replication": "database"} {
		if got := cfg.RuntimeParams[k]; got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

// A DSN setting does not win: the replica would parse the text differently.
func TestPinValueTextOverridesDSN(t *testing.T) {
	cfg, err := pgconn.ParseConfig("host=h dbname=db replication=database datestyle='ISO, DMY'")
	if err != nil {
		t.Fatal(err)
	}
	pinValueText(cfg)
	if got := cfg.RuntimeParams["datestyle"]; got != "ISO" {
		t.Errorf("datestyle = %q, want ISO", got)
	}
}
