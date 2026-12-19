package control

import (
	"context"
	"math"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
)

// List returns the declared keys and current registration state in key name order.
func (c *Controller) List(ctx context.Context, opts ...failpointcontrol.Option) ([]failpointcontrol.KeyState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := operationOptions("List", 0, opts); err != nil {
		return nil, err
	}
	return c.ListKeys(failpoint.Keys()), nil
}

// ListKeys snapshots registrations for the supplied keys in order, for paginated listings.
func (c *Controller) ListKeys(keys []failpoint.KeyInfo) []failpointcontrol.KeyState {
	c.registrations.mu.Lock()
	defer c.registrations.mu.Unlock()
	snapshot := c.registrations.registry.RegistrationsForKeys(keys)
	result := make([]failpointcontrol.KeyState, 0, len(snapshot))
	for _, key := range snapshot {
		info := failpointcontrol.KeyState{Key: key.Name, Kind: key.Kind, Class: key.Class, Description: key.Description}
		for _, state := range key.Registrations {
			reg := failpointcontrol.RegistrationState{
				Scope: state.Scope, Enabled: state.Action != failpoint.ActionNone && !state.Spent,
				Spent: state.Spent, Owner: c.registrationOwner(key.KeyInfo, state.Scope),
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

// registrationOwner matches the ledger entry against the registry so a process replacement
// at the same scope does not inherit control ownership. The caller holds the registrations lock.
func (c *Controller) registrationOwner(key failpoint.KeyInfo, scope map[string]string) failpointcontrol.Owner {
	entries := c.registrations.owned[key.Name]
	if len(entries) == 0 {
		return failpointcontrol.OwnerProcess
	}
	matcher, err := failpoint.MatchScope(scope, c.dimensions)
	if err != nil {
		return failpointcontrol.OwnerProcess
	}
	if i := indexOf(entries, matcher); i >= 0 && c.registrations.isCurrent(key, entries[i]) {
		return failpointcontrol.OwnerControl
	}
	return failpointcontrol.OwnerProcess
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
