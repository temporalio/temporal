package tests

import (
	"testing"
	"time"

	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/serverfailpoints"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/server/tests/testcore"
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

// TestChaosRules checks that the rules of testing.failpointRules reach the registry of a running
// server, at startup through WithChaos and again after a change of the setting.
func (s *failpointSuite) TestChaosRules() {
	env := testcore.NewEnv(s.T(), testcore.WithChaos(42,
		failpointrules.Rule{Key: matching.SkipSyncMatch.Name()},
	))
	registry := testcore.FailpointRegistry(env.GetTestCluster())
	scope := serverfailpoints.Scope(env.NamespaceID(), env.Namespace())
	tripped := func() bool { return matching.SkipSyncMatch.Trip(registry, scope...) }

	s.True(tripped(), "the rule that the server started with fires, since it has no probabilities")

	env.OverrideDynamicConfig(failpointrules.Setting, failpointrules.Config{
		Rules: []failpointrules.Rule{{Key: matching.SkipSyncMatch.Name(), Probability: new(0.0)}},
	})
	s.Await(func(s *failpointSuite) {
		s.False(tripped())
	}, 10*time.Second, 50*time.Millisecond)

	env.OverrideDynamicConfig(failpointrules.Setting, failpointrules.Config{
		Rules: []failpointrules.Rule{{Key: "matching.*"}},
	})
	s.Await(func(s *failpointSuite) {
		s.True(tripped())
	}, 10*time.Second, 50*time.Millisecond)
}
