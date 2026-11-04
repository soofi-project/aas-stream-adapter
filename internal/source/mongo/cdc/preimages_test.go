package cdc

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// A start without the privilege must fail, and the error must tell the
// operator what to grant. The injected enable stands in for the server's
// Unauthorized answer, so no auth-enabled MongoDB is needed.
func TestRequirePreImages_PrivilegeFailureIsFatalAndNamesPrivilege(t *testing.T) {
	unauthorized := mongo.CommandError{Code: 13, Name: "Unauthorized", Message: "not authorized on db to execute command collMod"}
	enable := func(context.Context, *mongo.Database, string) error { return unauthorized }

	err := requirePreImages(context.Background(), (&mongo.Client{}).Database("aas"), "submodels", enable)
	if err == nil {
		t.Fatal("requirePreImages returned nil for a failed enable; the source would start on the lossy path")
	}
	for _, want := range []string{"collMod", "createCollection", "MongoDB 6.0", "aas.submodels"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if !errors.Is(err, unauthorized) && !errors.As(err, new(mongo.CommandError)) {
		t.Errorf("error %q does not wrap the server's own error", err)
	}
}

func TestRequirePreImages_SuccessPassesThrough(t *testing.T) {
	enable := func(context.Context, *mongo.Database, string) error { return nil }
	if err := requirePreImages(context.Background(), (&mongo.Client{}).Database("aas"), "submodels", enable); err != nil {
		t.Fatalf("requirePreImages = %v, want nil", err)
	}
}
