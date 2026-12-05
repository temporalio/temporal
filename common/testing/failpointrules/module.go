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
	"time"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/testing/failpointscope"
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

type params struct {
	fx.In
	FailpointRegistry *failpoint.Registry
	Client            dynamicconfig.Client
	Logger            log.Logger
}

const defaultTraceDrainTimeout = 5 * time.Second

type applier struct {
	registry          *failpoint.Registry
	client            dynamicconfig.Client
	logger            log.Logger
	watcher           *configWatcher
	traceOut          io.Writer
	traceDrainTimeout time.Duration

	// The catalog keeps error identities stable across applies.
	errorCatalog map[string]error

	// The fields below are only used by applyValue, which the watcher serializes.

	// generated is the seed the server picked for a setting without one. It is picked once, so
	// changing the rules doesn't change the draws of the rules that stay.
	generated *uint64
	// seed and rules are the ones last applied.
	seed      uint64
	rules     []failpoint.Rule
	stopTrace func(context.Context) error
}

func newApplier(registry *failpoint.Registry, client dynamicconfig.Client, logger log.Logger) *applier {
	a := &applier{registry: registry, client: client, logger: logger, traceDrainTimeout: defaultTraceDrainTimeout, errorCatalog: faultinjection.RuleErrors()}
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
	return newApplier(p.FailpointRegistry, p.Client, p.Logger)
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
// after the removal. Bound trace draining because server shutdown can supply a context without a
// deadline.
func (a *applier) stop(ctx context.Context) error {
	a.watcher.Stop()
	if len(a.rules) > 0 {
		a.registry.ClearRules(failpoint.RuleSet{Seed: a.seed, Rules: a.rules})
	}
	// The watcher is stopped, so nothing else touches stopTrace.
	if a.stopTrace != nil {
		ctx, cancel := context.WithTimeout(ctx, a.traceDrainTimeout)
		defer cancel()
		if traceErr := a.stopTrace(ctx); traceErr != nil {
			a.logger.Warn("Dropped failpoint trace lines that were not written before shutdown", tag.Error(traceErr))
		}
	}
	return nil
}

// Start tracing just before the first rule installation to capture its activations and keep tests
// without rules quiet.
func (a *applier) startTrace() {
	if a.stopTrace != nil {
		return
	}
	out := a.traceOut
	if out == nil {
		out = os.Stdout
	}
	a.stopTrace = a.registry.Observe(failpoint.TraceTo(out))
}

func (a *applier) applyValue(raw any) error {
	spec, err := failpoint.DecodeRules(raw)
	if err != nil {
		return err
	}
	set, err := spec.Resolve(failpointscope.RuleDimensions, a.seedOf(spec, len(spec.Rules) > 0), a.errorCatalog)
	if err != nil {
		return err
	}
	seed, rules := set.Seed, set.Rules
	// Without rules to install or remove, the registry is not ours to change: a test can pass one that
	// already has rules.
	if len(rules) == 0 && len(a.rules) == 0 {
		return nil
	}
	if len(rules) > 0 {
		a.startTrace()
	}
	if err := a.registry.SetRules(set); err != nil {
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
