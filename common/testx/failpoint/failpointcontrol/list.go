package failpointcontrol

import "go.temporal.io/testx/failpoint"

// KeyClass distinguishes keys eligible for wildcard rules from exact-only keys.
type KeyClass = failpoint.KeyClass

const (
	KeyClassWildcard  = failpoint.KeyClassWildcard
	KeyClassExactOnly = failpoint.KeyClassExactOnly
)

// KeyState describes a declared key and all registrations for it.
type KeyState struct {
	Key           string
	Kind          failpoint.KeyKind
	Class         KeyClass
	Description   string
	Registrations []RegistrationState
}

// Action is the action reported for a registration.
type Action int32

const (
	ActionNone   Action = 0
	ActionReturn Action = 1
	ActionBlock  Action = 2
	ActionPanic  Action = 3
	ActionPause  Action = 4
	ActionCall   Action = 5
	// ActionSwitchOn reports a switch that takes its alternate branch.
	ActionSwitchOn Action = 6
)

// Recurrence describes how often a registration fires.
type Recurrence uint8

const (
	RecurrenceUnspecified Recurrence = iota
	RecurrenceOnce
	RecurrenceAlways
	RecurrenceTimes
)

// Owner describes who installed a registration.
type Owner uint8

const (
	OwnerUnspecified Owner = iota
	OwnerProcess
	OwnerControl
)

// RegistrationState describes the action registered for a single scope.
type RegistrationState struct {
	Scope map[string]string
	// Enabled reports whether the action is armed.
	Enabled bool
	// Spent registrations have used up their fires and fall through to broader registrations or rules.
	// Disabled registrations still match and mask broader registrations and rules.
	Spent          bool
	Owner          Owner
	Action         Action
	Recurrence     Recurrence
	RemainingFires int32
}
