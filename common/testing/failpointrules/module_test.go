package failpointrules

import (
	"errors"
	"testing"
	"testing/synctest"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

var (
	testKey      = failpoint.NewSwitch("failpointrules.test", "A key of the tests of failpointrules.")
	testDelayKey = failpoint.NewFaultKey("failpointrules.delay", "A key for holding calls during shutdown.")
)

func rulesValue(seed any, key string, fireProbability any) map[string]any {
	if fireProbability == nil {
		fireProbability = 1
	}
	rule := map[string]any{"key": key, "activationProbability": 1, "fireProbability": fireProbability}
	v := map[string]any{"rules": []any{rule}}
	if seed != nil {
		v["seed"] = seed
	}
	return v
}

func newTestApplier(t testing.TB, value any) (*applier, *failpoint.Registry, *dynamicconfig.MemoryClient) {
	registry := failpointtest.NewRegistry(t)
	client := dynamicconfig.NewMemoryClient()
	if value != nil {
		client.OverrideSetting(dynamicconfig.TestingFailpointRules, value)
	}
	// The applier gets a client that can't notify, so the tests apply changes by hand.
	return newApplier(newRuleController(registry), struct{ dynamicconfig.Client }{client}, log.NewNoopLogger()), registry, client
}

// constrainedClient has only a namespace-constrained value for every setting.
type constrainedClient struct{ value any }

func (c constrainedClient) GetValue(dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	return []dynamicconfig.ConstrainedValue{{Value: c.value, Constraints: dynamicconfig.Constraints{Namespace: "ns"}}}
}

type applierSuite struct {
	parallelsuite.Suite[*applierSuite]
}

func TestApplierSuite(t *testing.T) {
	parallelsuite.Run(t, &applierSuite{})
}

func (s *applierSuite) TestApplier() {

	s.Run("a rule fires its key only in the configured namespace ID", func(s *applierSuite) {
		a, registry, _ := newTestApplier(s.T(), failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{
				Key:                   testKey.Name(),
				Scope:                 map[string]string{failpointscope.NamespaceIDName: "id-1"},
				ActivationProbability: new(1.0),
				FireProbability:       new(1.0),
			}},
		})
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(s.Context(), registry, failpointscope.NamespaceScope("id-1")...))
		s.False(testKey.Trip(s.Context(), registry, failpointscope.NamespaceScope("id-2")...))
	})

	s.Run("refuses to start with an invalid value", func(s *applierSuite) {
		a, registry, _ := newTestApplier(s.T(), rulesValue(1, "failpointrules.undeclared", nil))
		s.ErrorContains(a.start(s.Context()), dynamicconfig.TestingFailpointRules.Key().String())
		s.False(testKey.Trip(s.Context(), registry))
	})

	s.Run("keeps the previous rules after an invalid update", func(s *applierSuite) {
		a, registry, client := newTestApplier(s.T(), rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 2))
		s.Error(a.watcher.Update())
		s.True(testKey.Trip(s.Context(), registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 0))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(s.Context(), registry))
	})

	s.Run("keeps the previous rules when an update has only constrained values", func(s *applierSuite) {
		a, registry, _ := newTestApplier(s.T(), rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		a.watcher.client = constrainedClient{value: rulesValue(1, testKey.Name(), 0)}
		s.ErrorContains(a.watcher.Update(), "takes no constraints")
		s.True(testKey.Trip(s.Context(), registry))
	})

	s.Run("removing the setting removes the rules that it applied", func(s *applierSuite) {
		a, registry, client := newTestApplier(s.T(), rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(s.Context(), registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, nil)
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(s.Context(), registry))
	})

	s.Run("stop removes the rules and ignores later updates", func(s *applierSuite) {
		a, registry, client := newTestApplier(s.T(), rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.NoError(a.stop(s.Context()))
		s.False(testKey.Trip(s.Context(), registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(s.Context(), registry))
		s.NoError(a.stop(s.Context()))
	})
}

func (s *applierSuite) TestModuleWithoutRegistry() {
	client := dynamicconfig.NewMemoryClient()
	client.OverrideSetting(dynamicconfig.TestingFailpointRules, map[string]any{"unknown": true})
	var registry *failpoint.Registry

	app := fxtest.New(s.T(),
		fx.Supply(
			registry,
			fx.Annotate(client, fx.As(new(dynamicconfig.Client))),
			fx.Annotate(log.NewNoopLogger(), fx.As(new(log.Logger))),
		),
		Module,
		StopBeforeDrain,
	)
	// Without failpoints the setting is not even read, so an invalid value is ignored.
	app.RequireStart()
	app.RequireStop()
}

func (s *applierSuite) TestModuleAppliesTheRulesWhenTheServerStarts() {
	client := dynamicconfig.NewMemoryClient()
	client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
	registry := failpointtest.NewRegistry(s.T())

	app := fxtest.New(s.T(),
		fx.Supply(
			registry,
			fx.Annotate(client, fx.As(new(dynamicconfig.Client))),
			fx.Annotate(log.NewNoopLogger(), fx.As(new(log.Logger))),
		),
		Module,
		fx.Invoke(func(registry *failpoint.Registry) {
			s.False(testKey.Trip(s.Context(), registry), "the graph is constructed before the rules apply")
		}),
	)
	s.False(testKey.Trip(s.Context(), registry))
	app.RequireStart()
	s.True(testKey.Trip(s.Context(), registry))
	app.RequireStop()
	s.False(testKey.Trip(s.Context(), registry))
}

func (s *applierSuite) TestModuleStopsBeforeServiceDrain() {
	s.Synctest(func(s *applierSuite) {
		client := dynamicconfig.NewMemoryClient()
		client.OverrideSetting(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{
				Key:                   testDelayKey.Name(),
				ActivationProbability: new(1.0),
				FireProbability:       new(1.0),
				Delay:                 &failpoint.DelaySpec{Min: new("1h"), Max: new("1h")},
			}},
		})
		registry := failpointtest.NewRegistry(s.T())
		done := make(chan error, 1)
		ctx := s.Context()
		app := fxtest.New(s.T(),
			fx.Supply(
				registry,
				fx.Annotate(client, fx.As(new(dynamicconfig.Client))),
				fx.Annotate(log.NewNoopLogger(), fx.As(new(log.Logger))),
			),
			Module,
			fx.Invoke(func(lc fx.Lifecycle) {
				lc.Append(fx.StopHook(func() error {
					synctest.Wait()
					select {
					case err := <-done:
						if err != nil {
							return err
						}
					default:
						return errors.New("configured delay still holds a call at service drain")
					}
					client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
					synctest.Wait()
					if registry.Configured() {
						return errors.New("a config update installed rules during service drain")
					}
					return nil
				}))
			}),
			StopBeforeDrain,
		)
		app.RequireStart()
		go func() { done <- testDelayKey.Fail(ctx, registry) }()
		synctest.Wait()
		s.Empty(done, "the configured delay should hold the call before shutdown")
		app.RequireStop()
		s.False(registry.Configured())
	})
}
