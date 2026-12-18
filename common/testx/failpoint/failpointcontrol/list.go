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
type Action failpoint.Action

const (
	ActionNone   = Action(failpoint.ActionNone)
	ActionReturn = Action(failpoint.ActionReturn)
	ActionBlock  = Action(failpoint.ActionBlock)
	ActionPanic  = Action(failpoint.ActionPanic)
	ActionPause  = Action(failpoint.ActionPause)
	ActionCall   = Action(failpoint.ActionCall)
	// ActionOn reports a switch that takes its alternate branch.
	ActionOn Action = -1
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
