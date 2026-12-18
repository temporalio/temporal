package control

import (
	"context"
	"math"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
)

// List returns the declared keys and current registration state in key name order.
func (c *Controller) List(context.Context) ([]failpointcontrol.KeyState, error) {
	return c.ListKeys(failpoint.Keys()), nil
}

// ListKeys snapshots registrations for the supplied keys in order, for paginated listings.
func (c *Controller) ListKeys(keys []failpoint.KeyInfo) []failpointcontrol.KeyState {
	snapshot := c.registrations.registry.RegistrationsForKeys(keys)
	result := make([]failpointcontrol.KeyState, 0, len(snapshot))
	for _, key := range snapshot {
		info := failpointcontrol.KeyState{Key: key.Name, Kind: key.Kind, Class: key.Class, Description: key.Description}
		for _, state := range key.Registrations {
			reg := failpointcontrol.RegistrationState{
				Scope: state.Scope, Enabled: state.Action != failpoint.ActionNone,
				Action: listAction(key.Kind, state.Action), RemainingFires: int32(min(state.RemainingFires, math.MaxInt32)), //nolint:gosec // clamped
			}
			switch {
			case state.Once:
				reg.Recurrence = failpointcontrol.RecurrenceOnce
			case state.RemainingFires > 0:
				reg.Recurrence = failpointcontrol.RecurrenceTimes
			case reg.Enabled:
				reg.Recurrence = failpointcontrol.RecurrenceAlways
			default:
			}
			info.Registrations = append(info.Registrations, reg)
		}
		result = append(result, info)
	}
	return result
}

func listAction(kind failpoint.KeyKind, action failpoint.Action) failpointcontrol.Action {
	switch action {
	case failpoint.ActionReturn:
		// A switch that returns true is on.
		if kind == failpoint.KeyKindSwitch {
			return failpointcontrol.ActionSwitchOn
		}
		return failpointcontrol.ActionReturn
	case failpoint.ActionBlock:
		return failpointcontrol.ActionBlock
	case failpoint.ActionPanic:
		return failpointcontrol.ActionPanic
	case failpoint.ActionPause:
		return failpointcontrol.ActionPause
	case failpoint.ActionCall:
		return failpointcontrol.ActionCall
	default:
		return failpointcontrol.ActionNone
	}
}
