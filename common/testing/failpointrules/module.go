// Package failpointrules sets a server's failpoint rules from the testing.failpointRules dynamic
// config setting, if the startup switch enabled failpoints.
package failpointrules

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"time"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// Module applies dynamicconfig.TestingFailpointRules as rules on the process's failpoint
// registry, if the startup switch enabled failpoints. Without them it installs nothing, subscribes
// to nothing and does not read the setting. Put it in the server process's graph, before the
// server's lifecycle hook, so the rules are in place before the services start.
var Module = fx.Options(
	fx.Provide(newApplierFromParams),
	fx.Invoke(func(lc fx.Lifecycle, a *applier) {
		if a != nil {
			lc.Append(fx.Hook{OnStart: a.start, OnStop: a.stop})
		}
	}),
)

// processSeed supplies one fallback seed per process so updates preserve the draws of unchanged rules.
var processSeed = sync.OnceValue(func() uint64 {
	//nolint:gosec // the seed makes a run repeatable; it is not a secret
	return rand.Uint64()
})

type params struct {
	fx.In
	Config            *config.Config
	FailpointRegistry *failpoint.Registry
	Client            dynamicconfig.Client
	Logger            log.Logger
}

type applier struct {
	registry *failpoint.Registry
	client   dynamicconfig.Client
	logger   log.Logger
	watcher  *configWatcher
	traceOut io.Writer

	// The watcher serializes applies. Stop reads these fields after stopping the watcher.

	// seed and rules are the ones last applied.
	seed  uint64
	rules []failpoint.Rule

	stopTrace func(context.Context) error
}

func newApplier(registry *failpoint.Registry, client dynamicconfig.Client, logger log.Logger) *applier {
	a := &applier{registry: registry, client: client, logger: logger, traceOut: os.Stdout}
	a.watcher = newConfigWatcher(client, dynamicconfig.TestingFailpointRules.Key(), a.applyValue, func(err error) {
		logger.Error("Keeping the previous failpoint rules", tag.Error(invalidValueError(err)))
	})
	return a
}

// newApplierFromParams returns nil without a failpoint registry.
func newApplierFromParams(p params) *applier {
	if p.FailpointRegistry == nil {
		return nil
	}
	a := newApplier(p.FailpointRegistry, p.Client, p.Logger)
	if interval := p.Config.Failpoints.PollInterval; interval > 0 {
		a.watcher.pollInterval = interval
	}
	return a
}

// start applies the setting. It fails if the setting is invalid, so the server doesn't start
// without the rules it was asked to run.
func (a *applier) start(context.Context) error {
	_, notifying := a.client.(dynamicconfig.NotifyingClient)
	a.logger.Info("Watching the failpoint rules setting",
		tag.Key(dynamicconfig.TestingFailpointRules.Key().String()),
		tag.NewBoolTag("notifying-client", notifying))
	if !notifying {
		a.logger.Warn("The dynamic config client does not notify of changes; the failpoint rules are read again at a fixed interval",
			tag.Key(dynamicconfig.TestingFailpointRules.Key().String()),
			tag.NewDurationTag("poll-interval", a.watcher.pollInterval))
	}
	if err := a.watcher.Start(); err != nil {
		return invalidValueError(err)
	}
	return nil
}

// stop removes the rules the applier installed and leaves rules that someone else put on the
// registry. The watcher waits for a running apply and ignores later ones, so no apply sets rules
// after the removal.
func (a *applier) stop(ctx context.Context) error {
	a.watcher.Stop()
	if len(a.rules) > 0 {
		a.registry.ClearRules(failpoint.RuleSet{Seed: a.seed, Rules: a.rules})
	}
	if a.stopTrace != nil {
		// Server shutdown may supply a context without a deadline.
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := a.stopTrace(ctx); err != nil {
			a.logger.Warn("Dropped failpoint trace lines that were not written before shutdown", tag.Error(err))
		}
	}
	return nil
}

func (a *applier) applyValue(raw any) error {
	spec, set, err := dynamicconfig.DecodeTestingFailpointRules(raw)
	if err != nil {
		return err
	}
	if spec.Seed == nil && len(set.Rules) > 0 {
		set.Seed = processSeed()
	}
	seed, rules := set.Seed, set.Rules
	// Without rules to install or remove, the registry is not ours to change: a test can pass one that
	// already has rules.
	if len(rules) == 0 && len(a.rules) == 0 {
		return nil
	}
	// Attach before publishing the rules so their first activations are traced.
	if len(rules) > 0 && a.stopTrace == nil {
		a.stopTrace = a.registry.Observe(failpoint.TraceTo(a.traceOut))
	}
	matchedPrevious, err := a.registry.SetRulesAndCheckPrevious(set, failpoint.RuleSet{
		Seed:  a.seed,
		Rules: a.rules,
	})
	if err != nil {
		return err
	}
	if !matchedPrevious {
		a.logger.Info("Superseded failpoint rules installed outside dynamic config",
			tag.Key(dynamicconfig.TestingFailpointRules.Key().String()))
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

func invalidValueError(err error) error {
	return fmt.Errorf("invalid dynamic config setting %s: %w", dynamicconfig.TestingFailpointRules.Key(), err)
}
