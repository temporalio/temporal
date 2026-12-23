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

func (s *ruleControllerSuite) TestRequiresConcreteRegistry() {
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{name: "nil"},
		{name: "FromCtx", registry: failpoint.FromCtx},
	} {
		s.Run(tc.name, func(s *ruleControllerSuite) {
			s.PanicsWithValue("failpoint: a rule controller needs a concrete registry", func() {
				failpoint.NewRuleController(tc.registry, nil)
			})
		})
	}
}

func (s *ruleControllerSuite) setOf(probability float64) failpoint.RuleSet {
	return failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(testSwitch.Name()),
		ActivationProbability: 1,
		FireProbability:       probability,
		Faults:                []failpoint.Fault{{}},
	}}}
}

func (s *ruleControllerSuite) TestControlRules() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	s.False(testSwitch.Trip(s.Context(), registry))

	s.NoError(controller.ApplyControl(s.setOf(1)))
	s.True(testSwitch.Trip(s.Context(), registry))
	s.NoError(controller.ApplyControl(s.setOf(0)))
	s.False(testSwitch.Trip(s.Context(), registry))

	controller.CloseControl()
	s.False(testSwitch.Trip(s.Context(), registry))
	s.ErrorIs(controller.ApplyControl(s.setOf(1)), failpoint.ErrRulesClosed)
}

func (s *ruleControllerSuite) TestInvalidControlRules() {
	controller := failpoint.NewRuleController(failpoint.NewRegistry(), nil)
	set := s.setOf(1)
	set.Rules[0].FireProbability = 2
	s.ErrorIs(controller.ApplyControl(set), failpoint.ErrInvalidRules)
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
		s.NoError(controller.ApplyControl(set))
		// The registry keeps its own copy, so editing the set leaves the installed rules intact.
		set.Rules[0].Faults[0].Delay = failpoint.Delay{}

		done := make(chan error, 1)
		go func() { done <- testFault.Fail(s.Context(), registry) }()
		synctest.Wait()
		s.Empty(done, "the delay of the installed rule was lost")

		controller.CloseControl()
		s.NoError(s.Rcv(done))
		s.False(registry.Configured())
	})
}

func (s *ruleControllerSuite) TestCloseLeavesEqualRulesReinstalledByAnotherWriter() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	original := s.setOf(1)
	s.NoError(controller.ApplyControl(original))
	s.NoError(registry.SetRules(s.setOf(0)))
	s.NoError(registry.SetRules(original))

	controller.CloseControl()
	s.True(testSwitch.Trip(s.Context(), registry))
}

func (s *ruleControllerSuite) TestConfigurationOwnsTheRules() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	s.NoError(controller.ApplyControl(s.setOf(1)))

	// Rules of the configuration displace those of control, and refuse its writes.
	_, err := controller.ApplyConfig(map[string]any{
		"seed": 7,
		"rules": []any{map[string]any{
			"key": testSwitch.Name(), "activationProbability": 1, "fireProbability": 0,
		}},
	})
	s.NoError(err)
	s.False(testSwitch.Trip(s.Context(), registry))
	s.ErrorIs(controller.ApplyControl(s.setOf(1)), failpoint.ErrRulesOwned)

	// A configuration without rules gives the control back.
	_, err = controller.ApplyConfig(nil)
	s.NoError(err)
	s.NoError(controller.ApplyControl(s.setOf(1)))
	s.True(testSwitch.Trip(s.Context(), registry))

	s.NoError(controller.ReleaseConfig())
	s.True(testSwitch.Trip(s.Context(), registry), "releasing the configuration leaves the rules of control")
}

func (s *ruleControllerSuite) TestReleaseConfigLeavesEqualRulesReinstalledByAnotherWriter() {
	registry := failpoint.NewRegistry()
	controller := failpoint.NewRuleController(registry, nil)
	_, err := controller.ApplyConfig(map[string]any{
		"seed": 1,
		"rules": []any{map[string]any{
			"key": testSwitch.Name(), "activationProbability": 1, "fireProbability": 1,
		}},
	})
	s.NoError(err)
	s.NoError(registry.SetRules(s.setOf(0)))
	s.NoError(registry.SetRules(s.setOf(1)))

	s.NoError(controller.ReleaseConfig())
	s.True(testSwitch.Trip(s.Context(), registry))
}
