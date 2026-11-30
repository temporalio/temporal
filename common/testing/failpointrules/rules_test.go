package failpointrules

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
)

var testKey = failpoint.NewSwitch("failpointrules.test", "A key of the tests of failpointrules.")

func TestConvert(t *testing.T) {
	t.Parallel()
	t.Run("valid value", func(t *testing.T) {
		t.Parallel()
		got, err := Convert(map[string]any{
			"seed": 42,
			"rules": []any{
				map[string]any{"key": testKey.Name(), "activationProbability": 0.5, "probability": 1},
				map[string]any{"key": "failpointrules.*"},
			},
		})
		require.NoError(t, err)
		require.Equal(t, Config{Seed: new(uint64(42)), Rules: []Rule{
			{Key: testKey.Name(), ActivationProbability: new(0.5), Probability: new(1.0)},
			{Key: "failpointrules.*"},
		}}, got)
		// An absent probability is 1, so a rule with only a key always fires.
		require.Equal(t, []failpoint.Rule{
			{Key: testKey.Name(), ActivationProbability: 0.5, Probability: 1},
			{Key: "failpointrules.*", ActivationProbability: 1, Probability: 1},
		}, got.failpointRules())
	})

	t.Run("no value", func(t *testing.T) {
		t.Parallel()
		got, err := Convert(nil)
		require.NoError(t, err)
		require.Empty(t, got.failpointRules())
	})

	t.Run("a Config is validated like raw data", func(t *testing.T) {
		t.Parallel()
		_, err := Convert(Config{Rules: []Rule{{Key: "failpointrules.undeclared"}}})
		require.ErrorContains(t, err, "not declared")
	})

	for name, value := range map[string]any{
		"unknown field":            map[string]any{"seeds": 1},
		"unknown rule field":       map[string]any{"rules": []any{map[string]any{"key": testKey.Name(), "action": "Return"}}},
		"namespace":                map[string]any{"rules": []any{map[string]any{"key": testKey.Name(), "namespace": "ns"}}},
		"undeclared key":           map[string]any{"rules": []any{map[string]any{"key": "failpointrules.undeclared"}}},
		"empty key":                map[string]any{"rules": []any{map[string]any{"probability": 0.5}}},
		"probability above one":    map[string]any{"rules": []any{map[string]any{"key": testKey.Name(), "probability": 1.5}}},
		"probability not a number": map[string]any{"rules": []any{map[string]any{"key": testKey.Name(), "probability": "high"}}},
		"duplicate rule": map[string]any{"rules": []any{
			map[string]any{"key": testKey.Name()}, map[string]any{"key": testKey.Name()}}},
		"fractional seed":   map[string]any{"seed": 0.5},
		"negative seed":     map[string]any{"seed": -1},
		"rules not a list":  map[string]any{"rules": "all"},
		"not a map":         []any{"rules"},
		"non-string key":    map[any]any{1: "a"},
		"nested non-string": map[string]any{"rules": []any{map[any]any{1: "a"}}},
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			t.Parallel()
			_, err := Convert(value)
			require.Error(t, err)
		})
	}
}
