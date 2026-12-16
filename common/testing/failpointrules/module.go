// Package failpointrules sets a server's failpoint rules from the testing.failpointRules dynamic
// config setting, if the startup switch enabled failpoints.
package failpointrules

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module applies dynamicconfig.TestingFailpointRules as rules on the process's failpoint
// registry, if the startup switch enabled failpoints. Without them it installs nothing, subscribes
// to nothing and does not read the setting. Put it in the server process's graph, before the
// server's lifecycle hook, so the rules are in place before the services start.
//
// The rules apply when the server starts. The construction of the graph, which includes the
// cluster metadata check against persistence, runs without them. A failpoint that a caller registers
// on the registry it supplies is already in place then.
var Module = fx.Options(
	fx.Provide(NewController, newApplierFromParams),
	fx.Invoke(func(lc fx.Lifecycle, a *applier) {
		if a != nil {
			lc.Append(fx.Hook{OnStart: a.start, OnStop: a.stop})
		}
	}),
)

// Controller serializes rule writes from dynamic config and the remote control service.
type Controller struct {
	registry *failpoint.Registry

	mu           sync.Mutex
	configSet    failpoint.RuleSet
	remoteSet    failpoint.RuleSet
	remoteClosed bool
}

func NewController(registry *failpoint.Registry) *Controller {
	return &Controller{registry: registry}
}

// ApplyRemote applies an RPC rule set when dynamic config has no rules installed.
func (c *Controller) ApplyRemote(set failpoint.RuleSet) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.remoteClosed {
		return serviceerror.NewUnavailable("failpoint control is shutting down")
	}
	if len(c.configSet.Rules) > 0 {
		return serviceerror.NewFailedPrecondition("testing.failpointRules owns the failpoint rules")
	}
	if err := c.registry.SetRules(set); err != nil {
		return serviceerror.NewInvalidArgument(err.Error())
	}
	c.remoteSet = set
	return nil
}

// CloseRemote stops RPC rule writes and releases delays from any rules they installed.
func (c *Controller) CloseRemote() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.remoteClosed = true
	if len(c.remoteSet.Rules) > 0 {
		c.registry.ClearRules(c.remoteSet)
		c.remoteSet = failpoint.RuleSet{}
	}
}

func (c *Controller) applyConfig(set failpoint.RuleSet) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(set.Rules) == 0 {
		if len(c.configSet.Rules) > 0 {
			c.registry.ClearRules(c.configSet)
		}
	} else {
		if err := c.registry.SetRules(set); err != nil {
			return err
		}
		c.remoteSet = failpoint.RuleSet{}
	}
	c.configSet = set
	return nil
}

type params struct {
	fx.In
	Controller *Controller
	Client     dynamicconfig.Client
	Logger     log.Logger
}

type applier struct {
	controller *Controller
	client     dynamicconfig.Client
	logger     log.Logger
	watcher    *configWatcher

	// The fields below are only used by applyValue, which the watcher serializes.

	// generated is the seed the server picked for a setting without one. It is picked once, so
	// changing the rules doesn't change the draws of the rules that stay.
	generated *uint64
	// seed and rules are the ones last applied.
	seed  uint64
	rules []failpoint.Rule
}

func newApplier(controller *Controller, client dynamicconfig.Client, logger log.Logger) *applier {
	a := &applier{controller: controller, client: client, logger: logger}
	a.watcher = newConfigWatcher(client, dynamicconfig.TestingFailpointRules.Key(), a.applyValue, func(err error) {
		logger.Error("Keeping the previous failpoint rules", tag.Error(invalidValueError(err)))
	})
	return a
}

// newApplierFromParams returns nil without a failpoint registry.
func newApplierFromParams(p params) *applier {
	if p.Controller.registry == nil {
		return nil
	}
	return newApplier(p.Controller, p.Client, p.Logger)
}

// start applies the setting. It fails if the setting is invalid, so the server doesn't start
// without the rules it was asked to run.
func (a *applier) start(context.Context) error {
	_, notifying := a.client.(dynamicconfig.NotifyingClient)
	a.logger.Info("Watching the failpoint rules setting",
		tag.Key(dynamicconfig.TestingFailpointRules.Key().String()),
		tag.NewBoolTag("notifying-client", notifying))
	if !notifying {
		a.logger.Warn("The dynamic config client does not notify of changes; changes to the failpoint rules need a restart",
			tag.Key(dynamicconfig.TestingFailpointRules.Key().String()))
	}
	if err := a.watcher.Start(); err != nil {
		return invalidValueError(err)
	}
	return nil
}

// stop removes the rules the applier installed and leaves rules that someone else put on the
// registry. The watcher waits for a running apply and ignores later ones, so no apply sets rules
// after the removal.
func (a *applier) stop(context.Context) error {
	a.watcher.Stop()
	return a.controller.applyConfig(failpoint.RuleSet{})
}

func (a *applier) applyValue(raw any) error {
	spec, err := failpoint.DecodeRules(raw)
	if err != nil {
		return err
	}
	set, err := spec.Resolve(failpointscope.RuleDimensions, a.seedOf(spec, len(spec.Rules) > 0))
	if err != nil {
		return err
	}
	seed, rules := set.Seed, set.Rules
	// Without rules to install or remove, the registry is not ours to change: a test can pass one that
	// already has rules.
	if len(rules) == 0 && len(a.rules) == 0 {
		return nil
	}
	if err := a.controller.applyConfig(set); err != nil {
		return err
	}
	switch {
	case len(rules) == 0 && len(a.rules) > 0:
		a.logger.Info("Removed the failpoint rules")
	case len(rules) > 0 && (seed != a.seed || !slices.EqualFunc(rules, a.rules, failpoint.Rule.Equal)):
		a.logger.Info("Applied the failpoint rules",
			tag.NewUInt64("failpoint-seed", seed),
			tag.NewBoolTag("failpoint-seed-generated", spec.Seed == nil),
			tag.NewInt("failpoint-rules", len(rules)),
		)
	default:
	}
	a.seed, a.rules = seed, rules
	return nil
}

// seedOf returns the setting's seed. Without one, it returns a seed the server picks the first time
// rules need one.
func (a *applier) seedOf(spec failpoint.RuleSetSpec, needed bool) uint64 {
	if spec.Seed != nil {
		return *spec.Seed
	}
	if needed && a.generated == nil {
		//nolint:gosec // the seed makes a run repeatable; it is not a secret
		a.generated = new(rand.Uint64())
	}
	if a.generated == nil {
		return 0
	}
	return *a.generated
}

func invalidValueError(err error) error {
	return fmt.Errorf("invalid dynamic config setting %s: %w", dynamicconfig.TestingFailpointRules.Key(), err)
}
