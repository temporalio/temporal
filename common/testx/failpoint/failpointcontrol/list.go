package failpointcontrol

import "go.temporal.io/testx/failpoint"

// KeyState describes a declared key and all registrations for it.
type KeyState struct {
	Key           string
	Kind          failpoint.KeyKind
	Class         failpoint.KeyClass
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

// RegistrationState describes the action registered for a single scope.
type RegistrationState struct {
	Scope          map[string]string
	Enabled        bool
	Action         Action
	Recurrence     Recurrence
	RemainingFires int32
}
