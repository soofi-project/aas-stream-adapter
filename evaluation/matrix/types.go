// Package matrix — see doc.go for the package overview.
package matrix

// RegistrationLevel identifies which of the five BasicEventElement
// registration positions (R1-R5) a RegistrationExpectation describes. See
// docs/superpowers/specs/2026-07-14-matrix-integration-tests-design.md §4.
type RegistrationLevel string

const (
	R1ExactElement    RegistrationLevel = "R1"
	R2DeepPath        RegistrationLevel = "R2"
	R3ParentContainer RegistrationLevel = "R3"
	R4WholeSubmodel   RegistrationLevel = "R4"
	R5Unregistered    RegistrationLevel = "R5"
)

// RegistrationLevelOrder is the canonical iteration order for registration
// levels, used by the bridge-matrix assertion loop.
var RegistrationLevelOrder = []RegistrationLevel{
	R1ExactElement,
	R2DeepPath,
	R3ParentContainer,
	R4WholeSubmodel,
	R5Unregistered,
}

// MatchKind describes how an observed event's path relates to the
// registration's observed path.
type MatchKind string

const (
	MatchNone       MatchKind = ""
	MatchExact      MatchKind = "exact"
	MatchAncestor   MatchKind = "ancestor"
	MatchDescendant MatchKind = "descendant"
)

// Granularity describes the shape of the event payload delivered.
type Granularity string

const (
	GranularityNone      Granularity = ""
	GranularityNative    Granularity = "native"
	GranularityContainer Granularity = "container"
)

// ScenarioIDs are the concrete identifiers a scenario run uses. Callers in
// #108-#111 generate fresh values per attempt; uniqueness and warmup are
// their concern, not the scenario table's.
type ScenarioIDs struct {
	ShellID     string
	SubmodelID  string
	ElementPath []string
}

// ExpectedEvent describes what a single registration should observe (or not
// observe) after a scenario's Mutate step runs.
type ExpectedEvent struct {
	Present                   bool
	Key                       string
	Match                     MatchKind
	Granularity               Granularity
	MinCount                  int
	AbsenceRequiresPriorEvent bool
}

// RegistrationExpectation pairs a registration level with what it should
// observe for one scenario.
type RegistrationExpectation struct {
	Level    RegistrationLevel
	Expected ExpectedEvent
}

// MatrixScenario is one entry in the S1-S9 change-scenario catalogue: a
// Seed/Mutate function pair plus the expected outcome at every registration
// level. Seed and Mutate take a live *BasyxAPI handle rather than a
// declarative mini-interpreter, matching the white-box style already used
// in internal/itest and cmd/adapter.
type MatrixScenario struct {
	ID            string
	Name          string
	Description   string
	Seed          func(*BasyxAPI, ScenarioIDs) error
	Mutate        func(*BasyxAPI, ScenarioIDs) error
	Registrations []RegistrationExpectation
}
