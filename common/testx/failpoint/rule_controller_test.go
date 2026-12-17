package failpoint_test

import (
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type ruleControllerSuite struct {
	parallelsuite.Suite[*ruleControllerSuite]
}

func TestRuleControllerSuite(t *testing.T) {
	parallelsuite.Run(t, &ruleControllerSuite{})
}

func (s *ruleControllerSuite) setOf(probability float64) failpoint.RuleSet {
	return failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(testSwitch.Name()),
		ActivationProbability: 1,
		FireProbability:       probability,
		Faults:                []failpoint.Fault{{}},
	}}}
}

func (s *ruleControllerSuite) TestRemoteRules() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	s.False(testSwitch.Trip(s.Context(), registry))

	s.NoError(controller.ApplyRemote(s.setOf(1)))
	s.True(testSwitch.Trip(s.Context(), registry))
	s.NoError(controller.ApplyRemote(s.setOf(0)))
	s.False(testSwitch.Trip(s.Context(), registry))

	controller.CloseRemote()
	s.False(testSwitch.Trip(s.Context(), registry))
	s.ErrorIs(controller.ApplyRemote(s.setOf(1)), failpoint.ErrRulesClosed)
}

func (s *ruleControllerSuite) TestInvalidRemoteRules() {
	controller := failpoint.NewRuleController(failpoint.NewRegistry(), nil)
	set := s.setOf(1)
	set.Rules[0].FireProbability = 2
	s.ErrorIs(controller.ApplyRemote(set), failpoint.ErrInvalidRules)
}

func (s *ruleControllerSuite) TestCloseReleasesTheDelaysOfRulesThatTheCallerEdited() {
	s.Synctest(func(s *ruleControllerSuite) {
		registry := failpoint.NewRegistry()
		controller := failpoint.NewRuleController(registry, nil)
		set := failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
			Key:                   failpoint.KeyPattern(testFault.Name()),
			ActivationProbability: 1,
			FireProbability:       1,
			Faults:                []failpoint.Fault{{Delay: failpoint.Delay{Min: time.Hour, Max: time.Hour}}},
		}}}
		s.NoError(controller.ApplyRemote(set))
		// The registry and the controller keep their own copies, so editing the set changes neither.
		set.Rules[0].Faults[0].Delay = failpoint.Delay{}

		done := make(chan error, 1)
		go func() { done <- testFault.Fail(s.Context(), registry) }()
		synctest.Wait()
		s.Empty(done, "the delay of the installed rule was lost")

		controller.CloseRemote()
		s.NoError(s.Rcv(done))
		s.False(registry.Configured())
	})
}

func (s *ruleControllerSuite) TestConfigurationOwnsTheRules() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	s.NoError(controller.ApplyRemote(s.setOf(1)))

	// Rules of the configuration displace those of remote control, and refuse its writes.
	_, err := controller.ApplyConfig(applierValue(7, testSwitch.Name(), 0))
	s.NoError(err)
	s.False(testSwitch.Trip(s.Context(), registry))
	s.ErrorIs(controller.ApplyRemote(s.setOf(1)), failpoint.ErrRulesOwned)

	// A configuration without rules gives the control back.
	_, err = controller.ApplyConfig(nil)
	s.NoError(err)
	s.NoError(controller.ApplyRemote(s.setOf(1)))
	s.True(testSwitch.Trip(s.Context(), registry))

	s.NoError(controller.ReleaseConfig())
	s.True(testSwitch.Trip(s.Context(), registry), "releasing the configuration leaves the rules of remote control")
}
