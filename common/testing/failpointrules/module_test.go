package failpointrules

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

var testKey = failpoint.NewSwitch("failpointrules.test", "A key of the tests of failpointrules.")

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func rulesValue(seed any, key string, probability any) map[string]any {
	if probability == nil {
		probability = 1
	}
	rule := map[string]any{"key": key, "activationProbability": 1, "probability": probability}
	v := map[string]any{"rules": []any{rule}}
	if seed != nil {
		v["seed"] = seed
	}
	return v
}

func newTestApplier(value any) (*applier, *failpoint.Registry, *dynamicconfig.MemoryClient) {
	registry := failpoint.NewRegistry()
	client := dynamicconfig.NewMemoryClient()
	if value != nil {
		client.OverrideSetting(dynamicconfig.TestingFailpointRules, value)
	}
	// The applier gets a client that can't notify, so the tests apply changes by hand.
	return newApplier(registry, struct{ dynamicconfig.Client }{client}, log.NewNoopLogger()), registry, client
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
	s.Run("logs that it watches the setting, and whether the client notifies", func(s *applierSuite) {
		for _, tc := range []struct {
			name      string
			client    dynamicconfig.Client
			notifying bool
		}{
			{name: "a client that notifies", client: dynamicconfig.NewMemoryClient(), notifying: true},
			{name: "a client that does not", client: struct{ dynamicconfig.Client }{dynamicconfig.NewMemoryClient()}},
		} {
			s.Run(tc.name, func(s *applierSuite) {
				logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
				logs := logger.StartCapture()
				a := newApplier(failpoint.NewRegistry(), tc.client, logger)
				s.NoError(a.start(s.Context()))

				logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
					Level:   testlogger.Info,
					Message: "Watching the failpoint rules setting",
					Tags: map[string]any{
						"key":              dynamicconfig.TestingFailpointRules.Key().String(),
						"notifying-client": tc.notifying,
					},
				})
			})
		}
	})

	s.Run("a rule fires its key", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
	})

	s.Run("refuses to start with an invalid value", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, "failpointrules.undeclared", nil))
		s.ErrorContains(a.start(s.Context()), dynamicconfig.TestingFailpointRules.Key().String())
		s.False(testKey.Trip(registry))
	})

	s.Run("keeps the previous rules after an invalid update", func(s *applierSuite) {
		a, registry, client := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 2))
		s.Error(a.watcher.Update())
		s.True(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 0))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
	})

	s.Run("refuses a setting that has only constrained values", func(s *applierSuite) {
		registry := failpoint.NewRegistry()
		a := newApplier(registry, constrainedClient{value: rulesValue(1, testKey.Name(), nil)}, log.NewNoopLogger())
		s.ErrorContains(a.start(s.Context()), "takes no constraints")
		s.False(testKey.Trip(registry))
	})

	s.Run("keeps the previous rules when an update has only constrained values", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		a.watcher.client = constrainedClient{value: rulesValue(1, testKey.Name(), 0)}
		s.ErrorContains(a.watcher.Update(), "takes no constraints")
		s.True(testKey.Trip(registry))
	})

	s.Run("picks one seed for a setting without one", func(s *applierSuite) {
		a, _, client := newTestApplier(rulesValue(nil, testKey.Name(), 0.5))
		s.NoError(a.start(s.Context()))
		seed := a.seed

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(nil, "failpointrules.*", 0.5))
		s.NoError(a.watcher.Update())
		s.Equal(seed, a.seed, "a change of the rules keeps the seed")

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(7, testKey.Name(), 0.5))
		s.NoError(a.watcher.Update())
		s.EqualValues(7, a.seed, "a seed of the setting wins")
	})

	s.Run("an absent setting leaves the rules of the registry", func(s *applierSuite) {
		a, registry, _ := newTestApplier(nil)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: failpoint.KeyPattern(testKey.Name()), ActivationProbability: 1, Probability: 1}}}))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
		s.NoError(a.stop(s.Context()))
		s.True(testKey.Trip(registry))
	})

	s.Run("removing the setting removes the rules that it applied", func(s *applierSuite) {
		a, registry, client := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, nil)
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
	})

	s.Run("stop leaves rules that someone else set after the applier", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		other := failpoint.Rule{Key: failpoint.KeyPattern(testKey.Name()), ActivationProbability: 1, Probability: 1}
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 2, Rules: []failpoint.Rule{other}}))
		s.NoError(a.stop(s.Context()))
		s.True(testKey.Trip(registry))
	})

	s.Run("traces the decisions of the rules that the setting has", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, testKey.Name(), nil))
		var out strings.Builder
		a.traceOut = &out
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
		s.NoError(a.stop(s.Context()))

		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		s.Len(lines, 2)
		for _, line := range lines {
			s.True(strings.HasPrefix(line, "CHAOS "), line)
		}
		s.Contains(lines[0], "event=activation")
		s.Contains(lines[1], "event=fire")
	})

	s.Run("stop does not wait for a trace that cannot be written", func(s *applierSuite) {
		a, registry, _ := newTestApplier(rulesValue(1, testKey.Name(), nil))
		release := make(chan struct{})
		defer close(release)
		a.traceOut = writerFunc(func(p []byte) (int, error) { <-release; return len(p), nil })
		a.traceDrainTimeout = 20 * time.Millisecond
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
		// The server stops with a context that has no deadline.
		s.NoError(a.stop(context.Background()))
	})

	s.Run("does not trace without rules", func(s *applierSuite) {
		a, registry, _ := newTestApplier(nil)
		var out strings.Builder
		a.traceOut = &out
		s.NoError(a.start(s.Context()))
		s.False(testKey.Trip(registry))
		s.NoError(a.stop(s.Context()))
		s.Empty(out.String())
	})

	s.Run("stop removes the rules and ignores later updates", func(s *applierSuite) {
		a, registry, client := newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.NoError(a.stop(s.Context()))
		s.False(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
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
	)
	// Without failpoints the setting is not even read, so an invalid value is ignored.
	app.RequireStart()
	app.RequireStop()
}
