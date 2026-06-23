package event

import "os"

const (
	IRIChangeTypeCreated = "https://fai2.cos.dfki.de/aas/ChangeType/Created"
	IRIChangeTypeUpdated = "https://fai2.cos.dfki.de/aas/ChangeType/Updated"
	IRIChangeTypeDeleted = "https://fai2.cos.dfki.de/aas/ChangeType/Deleted"
)

type ChangeTypeSemantics struct {
	Created string
	Updated string
	Deleted string
}

func LoadChangeTypeSemantics() ChangeTypeSemantics {
	s := ChangeTypeSemantics{
		Created: IRIChangeTypeCreated,
		Updated: IRIChangeTypeUpdated,
		Deleted: IRIChangeTypeDeleted,
	}
	if v := os.Getenv("AAS_EVENT_SEMID_CREATED"); v != "" {
		s.Created = v
	}
	if v := os.Getenv("AAS_EVENT_SEMID_UPDATED"); v != "" {
		s.Updated = v
	}
	if v := os.Getenv("AAS_EVENT_SEMID_DELETED"); v != "" {
		s.Deleted = v
	}
	return s
}
