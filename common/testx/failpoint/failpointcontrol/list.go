package failpointcontrol

import (
	"context"
	"math"

	"go.temporal.io/testx/failpoint"
)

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

// List returns the declared keys and current registration state in key name order.
func (c *Controller) List(context.Context) ([]KeyState, error) {
	return c.ListKeys(failpoint.Keys()), nil
}

// ListKeys snapshots registrations for the supplied keys in order, for paginated listings.
func (c *Controller) ListKeys(keys []failpoint.KeyInfo) []KeyState {
	snapshot := c.registrations.registry.RegistrationsForKeys(keys)
	result := make([]KeyState, 0, len(snapshot))
	for _, key := range snapshot {
		info := KeyState{Key: key.Name, Kind: key.Kind, Class: key.Class, Description: key.Description}
		for _, state := range key.Registrations {
			reg := RegistrationState{
				Scope: state.Scope, Enabled: state.Action != failpoint.ActionNone,
				Action: Action(state.Action), RemainingFires: int32(min(state.RemainingFires, math.MaxInt32)), //nolint:gosec // clamped
			}
			// A switch that returns true is on.
			if key.Kind == failpoint.KeyKindSwitch && state.Action == failpoint.ActionReturn {
				reg.Action = ActionOn
			}
			switch {
			case state.Once || state.RemainingFires == 1:
				reg.Recurrence = RecurrenceOnce
			case state.RemainingFires > 1:
				reg.Recurrence = RecurrenceTimes
			case reg.Enabled:
				reg.Recurrence = RecurrenceAlways
			default:
			}
			info.Registrations = append(info.Registrations, reg)
		}
		result = append(result, info)
	}
	return result
}
