package cdc

// RootOutcome is the net effect of one transaction on a single entity of a
// root table.
type RootOutcome int

const (
	// RootNone means the entity was created and removed again inside the
	// transaction: nothing observable happened.
	RootNone RootOutcome = iota
	// RootCreated means the entity did not exist before the commit and does
	// afterwards.
	RootCreated
	// RootUpdated means the entity existed before and after the commit,
	// whether the row was updated in place or replaced (delete followed by
	// insert of a new row with the same business identifier).
	RootUpdated
	// RootDeleted means the entity existed before the commit and is gone
	// afterwards.
	RootDeleted
)

// RootChange is the classified outcome for one business identifier.
type RootChange struct {
	// ID is the business identifier as resolved by the caller.
	ID      string
	Outcome RootOutcome
	// Last is the final change the commit made to this entity's root rows.
	Last Change
}

// ClassifyRootChanges reduces the changes a commit made to one root table to
// one outcome per business identifier, in first-seen order.
//
// BaSyx Go implements a PUT as a delete of the existing root row followed by
// an insert of a new row (new surrogate id, same business identifier) inside
// one transaction, so the first change alone is not the net effect. The
// outcome follows from the first and the last change of an entity:
//
//   - first Insert, last Delete: RootNone (created and removed again)
//   - first Insert, otherwise:   RootCreated
//   - first Update or Delete, last Delete: RootDeleted
//   - first Update or Delete, otherwise:   RootUpdated
//
// bizID resolves a change to its business identifier. A change it cannot
// resolve (empty result) is never merged with another one and keeps its own
// outcome. Changes of other tables are ignored.
func ClassifyRootChanges(changes []Change, table string, bizID func(Change) string) []RootChange {
	type state struct {
		first ChangeType
		last  Change
		id    string
	}
	var order []*state
	byID := make(map[string]*state)
	for _, c := range changes {
		if c.Table != table {
			continue
		}
		id := bizID(c)
		if id != "" {
			if s, ok := byID[id]; ok {
				s.last = c
				continue
			}
		}
		s := &state{first: c.Type, last: c, id: id}
		order = append(order, s)
		if id != "" {
			byID[id] = s
		}
	}

	out := make([]RootChange, 0, len(order))
	for _, s := range order {
		var o RootOutcome
		switch {
		case s.first == Insert && s.last.Type == Delete:
			o = RootNone
		case s.first == Insert:
			o = RootCreated
		case s.last.Type == Delete:
			o = RootDeleted
		default:
			o = RootUpdated
		}
		if o == RootNone {
			continue
		}
		out = append(out, RootChange{ID: s.id, Outcome: o, Last: s.last})
	}
	return out
}
