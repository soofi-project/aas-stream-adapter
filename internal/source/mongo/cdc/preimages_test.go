package cdc

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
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
	var cmdErr mongo.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != 13 {
		t.Errorf("error %q does not wrap the server's own Unauthorized error", err)
	}
}

func TestRequirePreImages_SuccessPassesThrough(t *testing.T) {
	enable := func(context.Context, *mongo.Database, string) error { return nil }
	if err := requirePreImages(context.Background(), (&mongo.Client{}).Database("aas"), "submodels", enable); err != nil {
		t.Fatalf("requirePreImages = %v, want nil", err)
	}
}

func TestChangeStreamImageModes(t *testing.T) {
	fd, before := ChangeStreamImageModes(true)
	if fd != options.Required || before != options.Required {
		t.Errorf("with pre-images: fullDocument=%v beforeChange=%v, want Required/Required", fd, before)
	}
	fd, before = ChangeStreamImageModes(false)
	if fd != options.UpdateLookup || before != options.WhenAvailable {
		t.Errorf("without pre-images: fullDocument=%v beforeChange=%v, want UpdateLookup/WhenAvailable", fd, before)
	}
}
