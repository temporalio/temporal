package tests

import (
	"testing"
	"time"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/service/matching"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

// TestChaosRules checks that the rules of testing.failpointRules reach the registry of a running
// server, at startup and again after a change of the setting, and that a failpoint and a rule for the
// name of a namespace apply to a call site that knows only the ID of the namespace.
func (s *failpointSuite) TestChaosRules() {
	// The setting is global, so the test needs a dedicated cluster. Its servers read the rules from
	// the setting, as a deployment's servers do.
	env := testcore.NewEnv(s.T(),
		testcore.WithDedicatedCluster(),
		testcore.WithDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Seed:  new(uint64(42)),
			Rules: []failpoint.RuleSpec{{Key: matching.SkipSyncMatch.Name(), ActivationProbability: new(1.0), Probability: new(1.0)}},
		}),
	)
	registry := testcore.FailpointRegistry(env.GetTestCluster())
	name := env.Namespace().String()
	scope := failpointscope.Scope(env.NamespaceID(), env.Namespace())
	idOnly := failpointscope.Scope(env.NamespaceID(), "")
	nameOnly := failpointscope.Scope("", env.Namespace())
	tripped := func() bool { return matching.SkipSyncMatch.Trip(registry, scope...) }
	trippedForID := func() bool { return matching.SkipSyncMatch.Trip(registry, idOnly...) }

	s.RunSequential("the rule that the server started with fires", func(s *failpointSuite) {
		s.True(tripped())
	})

	s.RunSequential("a rule that never fires replaces it", func(s *failpointSuite) {
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{Key: matching.SkipSyncMatch.Name(), ActivationProbability: new(1.0), Probability: new(0.0)}},
		})
		s.AwaitTrue(func() bool { return !tripped() }, 10*time.Second, 50*time.Millisecond)
	})

	s.RunSequential("a failpoint for the name of the namespace applies to a call site that knows the ID", func(s *failpointSuite) {
		fp := failpointtest.Inject(s.T(), registry, matching.SkipSyncMatch,
			failpointtest.Scoped(failpointscope.Namespace.Matches(name)))
		fp.On()
		// The namespace cache learns of a new namespace on its refresh.
		s.AwaitTrue(trippedForID, 10*time.Second, 50*time.Millisecond)
	})

	s.RunSequential("a rule for the name of the namespace applies to a call site that knows the ID", func(s *failpointSuite) {
		other := "other-" + name
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{
				{Key: matching.SkipSyncMatch.Name(), Scope: map[string]string{"namespace": other}, ActivationProbability: new(1.0), Probability: new(0.0)},
				{Key: matching.SkipSyncMatch.Name(), Scope: map[string]string{"namespace": name}, ActivationProbability: new(1.0), Probability: new(1.0)},
			},
		})
		s.AwaitTrue(trippedForID, 10*time.Second, 50*time.Millisecond)
		s.True(matching.SkipSyncMatch.Trip(registry, nameOnly...))
		s.False(matching.SkipSyncMatch.Trip(registry, failpointscope.Scope("", "elsewhere")...))
	})

	s.RunSequential("a rule for a key pattern replaces it", func(s *failpointSuite) {
		env.OverrideDynamicConfig(dynamicconfig.TestingFailpointRules, failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{Key: "matching.*", ActivationProbability: new(1.0), Probability: new(1.0)}},
		})
		s.AwaitTrue(tripped, 10*time.Second, 50*time.Millisecond)
	})
}
