package failpointrules

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

var testKey = failpoint.NewSwitch("failpointrules.test", "A key of the tests of failpointrules.")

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

func newTestApplier(t *testing.T, value any) (*applier, *failpoint.Registry, *dynamicconfig.MemoryClient) {
	t.Helper()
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

func TestApplier(t *testing.T) {
	t.Parallel()

	t.Run("a rule fires its key", func(t *testing.T) {
		t.Parallel()
		a, registry, _ := newTestApplier(t, rulesValue(1, testKey.Name(), nil))
		require.NoError(t, a.start(t.Context()))
		require.True(t, testKey.Trip(registry))
	})

	t.Run("refuses to start with an invalid value", func(t *testing.T) {
		t.Parallel()
		a, registry, _ := newTestApplier(t, rulesValue(1, "failpointrules.undeclared", nil))
		require.ErrorContains(t, a.start(t.Context()), dynamicconfig.TestingFailpointRules.Key().String())
		require.False(t, testKey.Trip(registry))
	})

	t.Run("keeps the previous rules after an invalid update", func(t *testing.T) {
		t.Parallel()
		a, registry, client := newTestApplier(t, rulesValue(1, testKey.Name(), nil))
		require.NoError(t, a.start(t.Context()))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 2))
		require.Error(t, a.watcher.Update())
		require.True(t, testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 0))
		require.NoError(t, a.watcher.Update())
		require.False(t, testKey.Trip(registry))
	})

	t.Run("refuses a setting that has only constrained values", func(t *testing.T) {
		t.Parallel()
		registry := failpoint.NewRegistry()
		a := newApplier(registry, constrainedClient{value: rulesValue(1, testKey.Name(), nil)}, log.NewNoopLogger())
		require.ErrorContains(t, a.start(t.Context()), "takes no constraints")
		require.False(t, testKey.Trip(registry))
	})

	t.Run("keeps the previous rules when an update has only constrained values", func(t *testing.T) {
		t.Parallel()
		a, registry, _ := newTestApplier(t, rulesValue(1, testKey.Name(), nil))
		require.NoError(t, a.start(t.Context()))

		a.watcher.client = constrainedClient{value: rulesValue(1, testKey.Name(), 0)}
		require.ErrorContains(t, a.watcher.Update(), "takes no constraints")
		require.True(t, testKey.Trip(registry))
	})

	t.Run("picks one seed for a setting without one", func(t *testing.T) {
		t.Parallel()
		a, _, client := newTestApplier(t, rulesValue(nil, testKey.Name(), 0.5))
		require.NoError(t, a.start(t.Context()))
		seed := a.seed

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(nil, "failpointrules.*", 0.5))
		require.NoError(t, a.watcher.Update())
		require.Equal(t, seed, a.seed, "a change of the rules keeps the seed")

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(7, testKey.Name(), 0.5))
		require.NoError(t, a.watcher.Update())
		require.EqualValues(t, 7, a.seed, "a seed of the setting wins")
	})

	t.Run("an absent setting leaves the rules of the registry", func(t *testing.T) {
		t.Parallel()
		a, registry, _ := newTestApplier(t, nil)
		require.NoError(t, registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: failpoint.KeyPattern(testKey.Name()), ActivationProbability: 1, Probability: 1}}}))
		require.NoError(t, a.start(t.Context()))
		require.True(t, testKey.Trip(registry))
		require.NoError(t, a.stop(t.Context()))
		require.True(t, testKey.Trip(registry))
	})

	t.Run("removing the setting removes the rules that it applied", func(t *testing.T) {
		t.Parallel()
		a, registry, client := newTestApplier(t, rulesValue(1, testKey.Name(), nil))
		require.NoError(t, a.start(t.Context()))
		require.True(t, testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, nil)
		require.NoError(t, a.watcher.Update())
		require.False(t, testKey.Trip(registry))
	})

	t.Run("stop removes the rules and ignores later updates", func(t *testing.T) {
		t.Parallel()
		a, registry, client := newTestApplier(t, rulesValue(1, testKey.Name(), nil))
		require.NoError(t, a.start(t.Context()))
		require.NoError(t, a.stop(t.Context()))
		require.False(t, testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
		require.NoError(t, a.watcher.Update())
		require.False(t, testKey.Trip(registry))
	})
}

func TestModuleWithoutRegistry(t *testing.T) {
	t.Parallel()
	client := dynamicconfig.NewMemoryClient()
	client.OverrideSetting(dynamicconfig.TestingFailpointRules, map[string]any{"unknown": true})
	var registry *failpoint.Registry

	app := fxtest.New(t,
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
