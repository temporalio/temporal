package control

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/internal/options"
)

// maxRules bounds the number of rules of a rule set.
const maxRules = 256

// Controller manages by-name registrations and rules for one registry.
type Controller struct {
	registrations registrations
	requests      requestLog
	rules         *failpoint.RuleController
	dimensions    map[string]failpoint.Dimension
}

var _ failpointcontrol.Control = (*Controller)(nil)

// New returns the controller for registry. Close it when control ends.
func New(registry *failpoint.Registry, dimensions map[string]failpoint.Dimension, rules *failpoint.RuleController) *Controller {
	if rules == nil {
		rules = failpoint.NewRuleController(registry, dimensions)
	} else if rules.Registry() != registry {
		//nolint:forbidigo // mismatched registries are a programming error
		panic("failpoint control: rule controller and control must use the same registry")
	}
	return &Controller{
		registrations: registrations{registry: registry, owned: make(map[string][]registration)},
		dimensions:    dimensions,
		rules:         rules,
	}
}

// Close removes the registrations and rules that control installed and releases its holds.
func (c *Controller) Close() {
	c.rules.CloseControl()
	c.registrations.disableAll(true)
}

// ApplyRules replaces the entire rule set when no configured rules are in force. A zero spec clears it.
func (c *Controller) ApplyRules(ctx context.Context, spec failpointcontrol.RuleSetSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(spec.Rules) > maxRules {
		return errorf(failpointcontrol.ErrInvalidArgument, "a rule set has at most %d rules", maxRules)
	}
	set, err := spec.Resolve(c.dimensions, 0)
	if err != nil {
		return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	err = c.rules.ApplyControl(set)
	if errors.Is(err, failpoint.ErrInvalidRules) {
		return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	return err
}

// Return injects an error or, with ErrorName, an error selected by declared name.
func (c *Controller) Return(ctx context.Context, key string, injected error, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, key, injection{action: failpointcontrol.ActionReturn, returned: injected}, opts)
}

// Block holds executions until released or their context ends.
func (c *Controller) Block(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, key, injection{action: failpointcontrol.ActionBlock}, opts)
}

// WaitBlocked waits for an execution to reach the block registered at the exact scope.
func (c *Controller) WaitBlocked(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	target, err := c.parseTarget(key, options.Resolve(opts...).Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	return c.registrations.waitBlocked(ctx, target)
}

// Panic makes the fault key panic with an error containing message.
func (c *Controller) Panic(ctx context.Context, key, message string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, key, injection{action: failpointcontrol.ActionPanic, message: message}, opts)
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Controller) Pause(ctx context.Context, key string, duration time.Duration, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, key, injection{action: failpointcontrol.ActionPause, duration: duration}, opts)
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Controller) EnableSwitch(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, key, injection{action: failpointcontrol.ActionSwitchOn}, opts)
}

type injection struct {
	action   failpointcontrol.Action
	returned error
	message  string
	duration time.Duration
}

func (c *Controller) inject(ctx context.Context, key string, in injection, opts []failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings := options.Resolve(opts...)
	return c.requests.once(ctx, key, in, settings, func() error {
		kind := failpoint.KeyKindFault
		if in.action == failpointcontrol.ActionSwitchOn {
			kind = failpoint.KeyKindSwitch
		}
		target, err := c.parseTarget(key, settings.Scope, kind)
		if err != nil {
			return err
		}
		if kind == failpoint.KeyKindSwitch {
			handle := failpoint.New(target.key.Switch)
			handle.On(c.registrations.options(target, handle, settings.Once)...)
			return c.registrations.set(target, handle, nil)
		}

		handle := failpoint.New(target.key.Fault)
		opts := c.registrations.options(target, handle, settings.Once)
		var wait func(context.Context) error
		switch in.action {
		case failpointcontrol.ActionReturn:
			if in.returned == nil {
				return errorf(failpointcontrol.ErrInvalidArgument, "an error or declared error name is required")
			}
			if name, ok := in.returned.(failpointcontrol.ErrorName); ok {
				in.returned, err = failpoint.ResolveError(string(name))
				if err != nil {
					return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
				}
			}
			handle.Return(in.returned, opts...)
		case failpointcontrol.ActionBlock:
			wait = handle.Block(opts...).WaitBlocked
		case failpointcontrol.ActionPanic:
			handle.Panic(errors.New(in.message), opts...)
		case failpointcontrol.ActionPause:
			if in.duration <= 0 {
				return errorf(failpointcontrol.ErrInvalidArgument, "pause duration must be positive")
			}
			handle.Pause(in.duration, opts...)
		}
		return c.registrations.set(target, handle, wait)
	})
}

// Remove removes the remote registration for the key and exact scope.
func (c *Controller) Remove(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := c.parseTarget(key, options.Resolve(opts...).Scope, 0)
	if err != nil {
		return err
	}
	c.registrations.disable(target, nil)
	return nil
}

// RemoveAll removes all remote registrations and releases the executions they hold.
func (c *Controller) RemoveAll(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.registrations.disableAll(false)
	return nil
}

const maxScopeBytes = 1024

type target struct {
	key     failpoint.KeyInfo
	matcher failpoint.Matcher
}

// ValidateTarget checks a target before transport validation or admission.
func (c *Controller) ValidateTarget(name string, scope map[string]string, kind failpoint.KeyKind) error {
	_, err := c.parseTarget(name, scope, kind)
	return err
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
