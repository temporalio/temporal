package testcore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/server/common/testing/serverfailpoints"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

func TestInjectFailpointIsLimitedToTheNamespace(t *testing.T) {
	env := NewEnv(t)
	registry := env.GetTestCluster().host.failpointRegistry

	fp := env.InjectFailpoint(matching.SkipSyncMatch, failpointtest.MayNotFire())

	require.Same(t, fp, registry.Get(matching.SkipSyncMatch, serverfailpoints.NamespaceID.Matches(env.NamespaceID().String())))
	require.Nil(t, registry.Get(matching.SkipSyncMatch, failpoint.AnyScope))
}

func TestWithChaos(t *testing.T) {
	// settingsOf returns the overrides of a test option, by key.
	settingsOf := func(opts ...TestOption) (testOptions, map[dynamicconfig.Key]any) {
		var o testOptions
		for _, opt := range opts {
			opt(&o)
		}
		settings := map[dynamicconfig.Key]any{}
		for _, c := range o.dynamicConfigSettings {
			settings[c.setting.Key()] = c.value
		}
		return o, settings
	}
	knob := dynamicconfig.TransferTaskBatchSize

	t.Run("sets the rules on a dedicated cluster", func(t *testing.T) {
		rules := []failpointrules.Rule{{Key: matching.SkipSyncMatch.Name(), Probability: new(0.5)}}
		o, settings := settingsOf(WithChaos(42, rules...))
		require.True(t, o.dedicatedCluster)
		require.Equal(t, failpointrules.Config{Seed: new(uint64(42)), Rules: rules}, settings[failpointrules.Setting.Key()])
	})

	t.Run("randomizes the settings from the seed", func(t *testing.T) {
		randomized := map[dynamicconfig.Key]map[any]bool{}
		for seed := uint64(1); seed <= 200; seed++ {
			_, settings := settingsOf(WithChaos(seed))
			for _, c := range chaosSettings {
				want, ok := failpoint.Pick(seed, c.setting.Key().String(), 0.25, c.values...)
				got, has := settings[c.setting.Key()]
				require.Equal(t, ok, has)
				if ok {
					require.Equal(t, want, got)
					if randomized[c.setting.Key()] == nil {
						randomized[c.setting.Key()] = map[any]bool{}
					}
					randomized[c.setting.Key()][got] = true
				}
			}
		}
		for _, c := range chaosSettings {
			require.Len(t, randomized[c.setting.Key()], len(c.values), c.setting.Key())
		}
	})

	t.Run("a setting of the test wins, in any order", func(t *testing.T) {
		seed := uint64(1)
		for ; ; seed++ {
			if _, ok := failpoint.Pick(seed, knob.Key().String(), 0.25, 1, 2, 10); ok {
				break
			}
		}
		_, before := settingsOf(WithDynamicConfig(knob, 5), WithChaos(seed))
		require.Equal(t, 5, before[knob.Key()])
		_, after := settingsOf(WithChaos(seed), WithDynamicConfig(knob, 5))
		require.Equal(t, 5, after[knob.Key()])
	})
}

func TestChaosSettingsReturnsCopies(t *testing.T) {
	key := dynamicconfig.TransferTaskBatchSize.Key()
	ChaosSettings()[key][0] = -1
	require.NotEqual(t, -1, ChaosSettings()[key][0])
}
