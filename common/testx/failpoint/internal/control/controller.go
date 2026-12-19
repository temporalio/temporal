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
	_ = c.registrations.disableAll(context.Background(), true)
}

// ApplyRules replaces the entire rule set when no configured rules are in force. A zero spec clears it.
func (c *Controller) ApplyRules(ctx context.Context, spec failpointcontrol.RuleSetSpec, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions("ApplyRules", options.RequestID, opts)
	if err != nil {
		return err
	}
	if len(spec.Rules) > maxRules {
		return errorf(failpointcontrol.ErrInvalidArgument, "a rule set has at most %d rules", maxRules)
	}
	for _, rule := range spec.Rules {
		if err := validateKeyLength(rule.Key); err != nil {
			return err
		}
	}
	if err := spec.ValidateExplicitNulls(); err != nil {
		return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	set, err := spec.Resolve(c.dimensions, 0)
	if err != nil {
		return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.requests.once(ctx, settings.RequestID, func() requestFingerprint {
		return fingerprintRules(set, spec, c.dimensions)
	}, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := c.rules.ApplyControl(set)
		if errors.Is(err, failpoint.ErrInvalidRules) {
			return controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
		}
		return err
	})
}

// Return injects an error or, with ErrorName, an error selected by declared name.
func (c *Controller) Return(ctx context.Context, key string, injected error, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, "Return", key, injection{action: failpointcontrol.ActionReturn, returned: injected}, opts)
}

// Block holds executions until released or their context ends.
func (c *Controller) Block(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, "Block", key, injection{action: failpointcontrol.ActionBlock}, opts)
}

// WaitBlocked waits for an execution to reach the block registered at the exact scope.
func (c *Controller) WaitBlocked(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions("WaitBlocked", options.Scope, opts)
	if err != nil {
		return err
	}
	target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
	if err != nil {
		return err
	}
	gate := c.registrations.blockGate(target)
	if gate == nil {
		return failpointcontrol.ErrNotBlocked
	}
	return gate.WaitBlocked(ctx)
}

// UnblockOne releases exactly one execution from the block at the exact key and scope.
func (c *Controller) UnblockOne(ctx context.Context, key string, injected error, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions("UnblockOne", options.ScopedMutation, opts)
	if err != nil {
		return err
	}
	return c.requests.once(ctx, settings.RequestID, func() requestFingerprint {
		return fingerprintRequest(key, injection{action: actionUnblockOne, returned: injected}, settings)
	}, func() error {
		target, err := c.parseTarget(key, settings.Scope, failpoint.KeyKindFault)
		if err != nil {
			return err
		}
		resolved, err := resolveError(injected)
		if err != nil {
			return err
		}
		return c.registrations.unblockOne(ctx, target, resolved)
	})
}

// Panic makes the fault key panic with an error containing message.
func (c *Controller) Panic(ctx context.Context, key, message string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, "Panic", key, injection{action: failpointcontrol.ActionPanic, message: message}, opts)
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Controller) Pause(ctx context.Context, key string, duration time.Duration, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, "Pause", key, injection{action: failpointcontrol.ActionPause, duration: duration}, opts)
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Controller) EnableSwitch(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	return c.inject(ctx, "EnableSwitch", key, injection{action: failpointcontrol.ActionSwitchOn}, opts)
}

// actionUnblockOne identifies a release in the request log. It is never a registration action.
const actionUnblockOne failpointcontrol.Action = -1

const (
	actionRemove     failpointcontrol.Action = -2
	actionRemoveAll  failpointcontrol.Action = -3
	actionApplyRules failpointcontrol.Action = -4
)

type injection struct {
	action   failpointcontrol.Action
	returned error
	message  string
	duration time.Duration
}

func (c *Controller) inject(ctx context.Context, operation, key string, in injection, opts []failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions(operation, options.Injection, opts)
	if err != nil {
		return err
	}
	return c.requests.once(ctx, settings.RequestID, func() requestFingerprint {
		return fingerprintRequest(key, in, settings)
	}, func() error {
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
			return c.registrations.set(ctx, target, handle, nil)
		}

		handle := failpoint.New(target.key.Fault)
		opts := c.registrations.options(target, handle, settings.Once)
		var gate *failpoint.Gate
		switch in.action {
		case failpointcontrol.ActionReturn:
			if in.returned == nil {
				return errorf(failpointcontrol.ErrInvalidArgument, "an error or declared error name is required")
			}
			resolved, err := resolveError(in.returned)
			if err != nil {
				return err
			}
			handle.Return(resolved, opts...)
		case failpointcontrol.ActionBlock:
			gate = handle.Block(opts...)
		case failpointcontrol.ActionPanic:
			handle.Panic(errors.New(in.message), opts...)
		case failpointcontrol.ActionPause:
			if in.duration <= 0 {
				return errorf(failpointcontrol.ErrInvalidArgument, "pause duration must be positive")
			}
			handle.Pause(in.duration, opts...)
		default:
			return errorf(failpointcontrol.ErrInvalidArgument, "unsupported failpoint action %d", in.action)
		}
		return c.registrations.set(ctx, target, handle, gate)
	})
}

func resolveError(injected error) (resolved, err error) {
	name, ok := injected.(failpointcontrol.ErrorName)
	if !ok {
		return injected, nil
	}
	resolved, err = failpoint.ResolveError(string(name))
	if err != nil {
		return nil, controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	return resolved, nil
}

// Remove removes the control-owned registration for the key and exact scope.
func (c *Controller) Remove(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions("Remove", options.ScopedMutation, opts)
	if err != nil {
		return err
	}
	return c.requests.once(ctx, settings.RequestID, func() requestFingerprint {
		return fingerprintRequest(key, injection{action: actionRemove}, settings)
	}, func() error {
		target, err := c.parseTarget(key, settings.Scope, 0)
		if err != nil {
			return err
		}
		return c.registrations.disable(ctx, target, nil)
	})
}

// RemoveAll removes all control-owned registrations and releases the executions they hold.
func (c *Controller) RemoveAll(ctx context.Context, opts ...failpointcontrol.Option) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	settings, err := operationOptions("RemoveAll", options.RequestID, opts)
	if err != nil {
		return err
	}
	return c.requests.once(ctx, settings.RequestID, func() requestFingerprint {
		return fingerprintRequest("", injection{action: actionRemoveAll}, options.Settings{})
	}, func() error {
		return c.registrations.disableAll(ctx, false)
	})
}

func operationOptions(operation string, allowed options.Kind, opts []failpointcontrol.Option) (options.Settings, error) {
	settings := options.Resolve(opts...)
	if err := settings.Validate(operation, allowed); err != nil {
		return settings, controlError{cause: failpointcontrol.ErrInvalidArgument, message: err.Error()}
	}
	return settings, nil
}

const (
	maxScopeBytes = 1024
	maxKeyBytes   = 128
)

func validateKeyLength(key string) error {
	if len(key) > maxKeyBytes {
		return errorf(failpointcontrol.ErrInvalidArgument, "failpoint key %q exceeds %d bytes", DiagnosticKey(key), maxKeyBytes)
	}
	return nil
}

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
	if err := validateKeyLength(name); err != nil {
		return target{}, err
	}
	key, ok := failpoint.LookupKey(name)
	if !ok {
		keys := failpoint.Keys()
		names := make([]string, 0, len(keys))
		for _, known := range keys {
			names = append(names, DiagnosticKey(known.Name))
		}
		return target{}, errorf(failpointcontrol.ErrNotFound, "unknown failpoint %q; known keys: %s", DiagnosticKey(name), strings.Join(names, ", "))
	}
	if kind != 0 && key.Kind != kind {
		return target{}, errorf(failpointcontrol.ErrInvalidArgument, "operation requires a %s key; %q is a %s key", kind, DiagnosticKey(name), key.Kind)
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
