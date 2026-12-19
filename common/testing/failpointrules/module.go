// Package failpointrules sets a server's failpoint rules from the testing.failpointRules dynamic
// config setting, if the startup switch enabled failpoints.
package failpointrules

import (
	"context"
	"fmt"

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
	fx.Provide(newRuleController, newApplierFromParams),
	fx.Invoke(func(lc fx.Lifecycle, a *applier) {
		if a != nil {
			lc.Append(fx.Hook{OnStart: a.start, OnStop: a.stop})
		}
	}),
)

// StopBeforeDrain stops the config watcher and releases its rules before services drain.
// Install it after the server's lifecycle hook because Fx stops hooks in reverse order.
var StopBeforeDrain = fx.Invoke(func(lc fx.Lifecycle, a *applier) {
	if a != nil {
		lc.Append(fx.StopHook(a.stop))
	}
})

// newRuleController returns the controller of the process's registry, whose rules the dynamic config
// and the failpoint control service write. It is nil without a registry.
func newRuleController(registry *failpoint.Registry) *failpoint.RuleController {
	if registry == nil {
		return nil
	}
	return failpoint.NewRuleController(registry, failpointscope.RuleDimensions)
}

type params struct {
	fx.In
	Registry   *failpoint.Registry
	Controller *failpoint.RuleController
	Client     dynamicconfig.Client
	Logger     log.Logger
}

type applier struct {
	controller *failpoint.RuleController
	client     dynamicconfig.Client
	logger     log.Logger
	watcher    *configWatcher
}

func newApplier(controller *failpoint.RuleController, client dynamicconfig.Client, logger log.Logger) *applier {
	a := &applier{controller: controller, client: client, logger: logger}
	a.watcher = newConfigWatcher(client, dynamicconfig.TestingFailpointRules.Key(), a.applyValue, func(err error) {
		logger.Error("Keeping the previous failpoint rules", tag.Error(invalidValueError(err)))
	})
	return a
}

// newApplierFromParams returns nil without a failpoint registry.
func newApplierFromParams(p params) *applier {
	if p.Registry == nil {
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
	a.controller.ReleaseConfig()
	return nil
}

func (a *applier) applyValue(raw any) error {
	result, err := a.controller.ApplyConfig(raw)
	if err != nil {
		return err
	}
	switch {
	case result.Removed:
		a.logger.Info("Removed the failpoint rules")
	case result.Installed:
		a.logger.Info("Applied the failpoint rules",
			tag.NewUInt64("failpoint-seed", result.Seed),
			tag.NewBoolTag("failpoint-seed-generated", result.SeedGenerated),
			tag.NewInt("failpoint-rules", result.Rules),
		)
	default:
	}
	return nil
}

func invalidValueError(err error) error {
	return fmt.Errorf("invalid dynamic config setting %s: %w", dynamicconfig.TestingFailpointRules.Key(), err)
}
