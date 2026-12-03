package service_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	// The services declare their failpoint keys when their packages are initialized.
	_ "go.temporal.io/server/service/history"
	_ "go.temporal.io/server/service/matching"
	"go.temporal.io/testx/failpoint"
)

// noChaosKeys lists the keys that chaos rules must not fire by pattern. Update it when a key is
// declared or stops being declared failpoint.NoChaos.
var noChaosKeys = []string{}

func TestNoChaosKeys(t *testing.T) {
	var got []string
	for _, key := range failpoint.Keys() {
		if key.Class == failpoint.KeyClassNoChaos {
			got = append(got, key.Name)
		}
	}
	require.ElementsMatch(t, noChaosKeys, got, "NoChaos keys changed; update noChaosKeys")
}

func TestWildcardRuleSkipsNoChaosKeys(t *testing.T) {
	registry := failpoint.NewRegistry()
	require.NoError(t, registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: "*", ActivationProbability: 1, Probability: 1}}}))
	keys := failpoint.Keys()
	require.NotEmpty(t, keys)
	for _, key := range keys {
		if key.ValueType != nil {
			// Rules fire only switches.
			continue
		}
		fired := key.Switch.Trip(registry)
		switch key.Class {
		case failpoint.KeyClassNoChaos:
			require.False(t, fired, "a * rule fired the NoChaos key %s", key.Name)
		case failpoint.KeyClassChaos:
			require.True(t, fired, "a * rule did not fire the key %s", key.Name)
		default:
		}
	}
}
