// Package failpointrules configures the chaos rules of a server, if the startup switch enabled
// failpoints, from the testing.failpointRules dynamic config setting.
package failpointrules

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module applies dynamicconfig.TestingFailpointRules to the chaos rules of the failpoint registry of
// the process, if the startup switch enabled failpoints; without them it installs nothing,
// subscribes to nothing and does not read the setting. It belongs in the graph of the server
// process, before the server's lifecycle hook, so the rules are in place before the services start.
var Module = fx.Options(
	fx.Provide(newApplierFromParams),
	fx.Invoke(func(lc fx.Lifecycle, a *applier) {
		if a != nil {
			lc.Append(fx.Hook{OnStart: a.start, OnStop: a.stop})
		}
	}),
)

type params struct {
	fx.In
	FailpointRegistry *failpoint.Registry
	Client            dynamicconfig.Client
	Logger            log.Logger
}

// newApplierFromParams returns nil without a failpoint registry.
func newApplierFromParams(p params) *applier {
	if p.FailpointRegistry == nil {
		return nil
	}
	return newApplier(p.FailpointRegistry, p.Client, p.Logger)
}

type applier struct {
	registry *failpoint.Registry
	client   dynamicconfig.Client
	logger   log.Logger
	watcher  *configWatcher

	// The fields below are only used by applyValue, which the watcher serializes.

	// generated is the seed that the server picked for a setting without one. It is picked once,
	// so that a change of the rules doesn't change the draws of the rules that stay.
	generated *uint64
	// seed and rules are those that were last applied.
	seed  uint64
	rules []failpoint.Rule
}

func newApplier(registry *failpoint.Registry, client dynamicconfig.Client, logger log.Logger) *applier {
	a := &applier{registry: registry, client: client, logger: logger}
	a.watcher = newConfigWatcher(client, dynamicconfig.TestingFailpointRules.Key(), a.applyValue, func(err error) {
		logger.Error("Keeping the previous failpoint rules", tag.Error(invalidValueError(err)))
	})
	return a
}

// start applies the setting, and fails if it is invalid, so the server doesn't start without the
// rules that it was asked to run.
func (a *applier) start(context.Context) error {
	if _, ok := a.client.(dynamicconfig.NotifyingClient); !ok {
		a.logger.Warn("The dynamic config client does not notify of changes; changes to the failpoint rules need a restart",
			tag.Key(dynamicconfig.TestingFailpointRules.Key().String()))
	}
	if err := a.watcher.Start(); err != nil {
		return invalidValueError(err)
	}
	return nil
}

// stop removes the rules that the applier installed, and leaves the rules that somebody else put
// on the registry. The watcher waits for an apply that is running and ignores the later ones, so
// none sets rules after the removal.
func (a *applier) stop(context.Context) error {
	a.watcher.Stop()
	if len(a.rules) == 0 {
		return nil
	}
	return a.registry.SetRules(0, nil)
}

func (a *applier) applyValue(raw any) error {
	spec, err := failpoint.DecodeRules(raw)
	if err != nil {
		return err
	}
	rules, err := spec.Resolve(failpointscope.RuleDimensions)
	if err != nil {
		return err
	}
	seed := a.seedOf(spec, len(rules) > 0)
	// Without rules to install or to remove, the registry is not ours to change: a test can pass
	// one that has rules already.
	if len(rules) == 0 && len(a.rules) == 0 {
		return nil
	}
	if err := a.registry.SetRules(seed, rules); err != nil {
		return err
	}
	switch {
	case len(rules) == 0 && len(a.rules) > 0:
		a.logger.Info("Removed the failpoint chaos rules")
	case len(rules) > 0 && (seed != a.seed || !slices.Equal(rules, a.rules)):
		a.logger.Info("Applied the failpoint chaos rules",
			tag.NewUInt64("failpoint-seed", seed), tag.NewBoolTag("failpoint-seed-generated", spec.Seed == nil), tag.NewInt("failpoint-rules", len(rules)))
	default:
	}
	a.seed, a.rules = seed, rules
	return nil
}

// seedOf returns the seed of the setting, or one that the server picks the first time that rules
// need a seed.
func (a *applier) seedOf(spec failpoint.RulesSpec, needed bool) uint64 {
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
