package control

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
)

// maxRules bounds the number of rules of a rule set.
const maxRules = 256

// Controller manages by-name registrations and rules for one registry.
type Controller struct {
	registrations registrations
	rules         *failpoint.RuleController
	dimensions    map[string]failpoint.Dimension
}

var _ failpointcontrol.Control = (*Controller)(nil)

// New returns the controller for registry. Close it when control ends.
func New(registry *failpoint.Registry, dimensions map[string]failpoint.Dimension, rules *failpoint.RuleController) *Controller {
	if rules == nil {
		rules = failpoint.NewRuleController(registry, dimensions)
	}
	return &Controller{
		registrations: registrations{registry: registry, owned: make(map[string][]registration)},
		dimensions:    dimensions,
		rules:         rules,
	}
}

// Close removes the registrations and rules that remote control installed and releases its holds.
func (c *Controller) Close() {
	c.rules.CloseRemote()
	c.registrations.disableAll(true)
}

// ApplyRules replaces the entire rule set when no configured rules are in force. A zero spec clears it.
func (c *Controller) ApplyRules(_ context.Context, spec failpointcontrol.RuleSetSpec) error {
	if len(spec.Rules) > maxRules {
		return errorf(failpoint.ErrInvalidRules, "a rule set has at most %d rules", maxRules)
	}
	set, err := spec.Resolve(c.dimensions, 0)
	if err != nil {
		return controlError{cause: failpoint.ErrInvalidRules, message: err.Error()}
	}
	return c.rules.ApplyRemote(set)
}

// Return injects an error or, with ErrorName, an error selected by declared name.
func (c *Controller) Return(_ context.Context, key string, injected error, opts ...failpointcontrol.Option) error {
	settings := failpointcontrol.ResolveOptions(opts...)
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	if injected == nil {
		return errorf(failpointcontrol.ErrInvalidArgument, "an error or declared error name is required")
	}
	if name, ok := injected.(failpointcontrol.ErrorName); ok {
		injected, err = failpoint.ResolveError(string(name))
		if err != nil {
			return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
		}
	}
	handle := failpoint.New(target.key.Fault)
	handle.Return(injected, c.registrations.options(target, handle, settings.Once)...)
	return c.registrations.set(target, handle, nil)
}

// Block holds executions until released or their context ends.
func (c *Controller) Block(_ context.Context, key string, opts ...failpointcontrol.Option) error {
	settings := failpointcontrol.ResolveOptions(opts...)
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	handle := failpoint.New(target.key.Fault)
	wait := handle.Block(c.registrations.options(target, handle, settings.Once)...).WaitBlocked
	return c.registrations.set(target, handle, wait)
}

// WaitForBlock waits for an execution to reach the block registered at the exact scope.
func (c *Controller) WaitForBlock(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	target, err := c.parseTarget(key, failpointcontrol.ResolveOptions(opts...).Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	return c.registrations.waitForBlock(ctx, target)
}

// Panic makes the fault key panic with an error containing message.
func (c *Controller) Panic(_ context.Context, key, message string, opts ...failpointcontrol.Option) error {
	settings := failpointcontrol.ResolveOptions(opts...)
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	handle := failpoint.New(target.key.Fault)
	handle.Panic(errors.New(message), c.registrations.options(target, handle, settings.Once)...)
	return c.registrations.set(target, handle, nil)
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Controller) Pause(_ context.Context, key string, duration time.Duration, opts ...failpointcontrol.Option) error {
	settings := failpointcontrol.ResolveOptions(opts...)
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	if duration <= 0 {
		return errorf(failpointcontrol.ErrInvalidArgument, "pause duration must be positive and fit in a time.Duration")
	}
	handle := failpoint.New(target.key.Fault)
	handle.Pause(duration, c.registrations.options(target, handle, settings.Once)...)
	return c.registrations.set(target, handle, nil)
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Controller) EnableSwitch(_ context.Context, key string, opts ...failpointcontrol.Option) error {
	settings := failpointcontrol.ResolveOptions(opts...)
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindSwitch)
	if err != nil {
		return err
	}
	handle := failpoint.New(target.key.Switch)
	handle.On(c.registrations.options(target, handle, settings.Once)...)
	return c.registrations.set(target, handle, nil)
}

// Disable removes the remote registration for the key and exact scope.
func (c *Controller) Disable(_ context.Context, key string, opts ...failpointcontrol.Option) error {
	target, err := c.parseTarget(key, failpointcontrol.ResolveOptions(opts...).Scope, 0)
	if err != nil {
		return err
	}
	c.registrations.disable(target, nil)
	return nil
}

// DisableAll removes all remote registrations and releases the executions they hold.
func (c *Controller) DisableAll(context.Context) error {
	c.registrations.disableAll(false)
	return nil
}

const maxScopeBytes = 1024

type target struct {
	key     failpoint.KeyInfo
	matcher failpoint.Matcher
}

func (c *Controller) parseTarget(name string, scope map[string]string, kind failpoint.KeyKind) (target, error) {
	if name == "" {
		return target{}, errorf(failpointcontrol.ErrInvalidArgument, "a failpoint key is required")
	}
	key, ok := failpoint.LookupKey(name)
	if !ok {
		keys := failpoint.Keys()
		names := make([]string, 0, len(keys))
		for _, known := range keys {
			names = append(names, known.Name)
		}
		return target{}, errorf(failpointcontrol.ErrNotFound, "unknown failpoint %q; known keys: %s", name, strings.Join(names, ", "))
	}
	if kind != 0 && key.Kind != kind {
		return target{}, errorf(failpointcontrol.ErrInvalidArgument, "operation requires a %s key; %q is a %s key", kind, name, key.Kind)
	}
	size := 0
	for dimension, value := range scope {
		size += len(dimension) + len(value)
		if size > maxScopeBytes {
			return target{}, errorf(failpointcontrol.ErrInvalidArgument, "scope exceeds %d bytes", maxScopeBytes)
		}
	}
	matcher, err := failpoint.MatchScope(scope, c.dimensions)
	if err != nil {
		return target{}, controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	return target{key: key, matcher: matcher}, nil
}
