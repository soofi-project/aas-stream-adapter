package wiring

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// The prior image (#264) is set on the submodel stream's deriver only, and
// never with SOURCE_CONTENT_READ=live, where the read would already see the
// commit. The maintainer stream is whole-entity and never needs it.
func TestPGStreamAttachesPriorImage(t *testing.T) {
	cases := []struct {
		name   string
		stream string
		prior  bool
		read   config.ContentRead
		want   bool
	}{
		{"submodel stream, requested", PGStreamSubmodel, true, config.ContentReadReplica, true},
		{"submodel stream, default read", PGStreamSubmodel, true, "", true},
		{"submodel stream, not requested", PGStreamSubmodel, false, config.ContentReadReplica, false},
		{"submodel stream, live read", PGStreamSubmodel, true, config.ContentReadLive, false},
		{"maintainer stream", PGStreamMaintainer, true, config.ContentReadReplica, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := pgStream(c.stream, nil, config.SourceConfig{AttachSubmodelPriorImage: c.prior, ContentRead: c.read})
			d, ok := spec.Deriver.(*pgSubmodel.Deriver)
			if !ok {
				t.Fatalf("deriver is %T, want *submodel.Deriver", spec.Deriver)
			}
			if d.AttachPriorImage != c.want {
				t.Errorf("AttachPriorImage = %v, want %v", d.AttachPriorImage, c.want)
			}
		})
	}
}
