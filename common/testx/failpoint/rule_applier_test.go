package failpoint

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type applierSuite struct {
	parallelsuite.Suite[*applierSuite]
}

func TestApplierSuite(t *testing.T) {
	parallelsuite.Run(t, &applierSuite{})
}

func applierValue(seed any, key string, fireProbability any) map[string]any {
	rule := map[string]any{"key": key, "activationProbability": 1, "fireProbability": fireProbability}
	value := map[string]any{"rules": []any{rule}}
	if seed != nil {
		value["seed"] = seed
	}
	return value
}

var applierSwitch = NewSwitch("applier.switch", "A switch for configuration tests.")

func newApplier(t testing.TB) (*RuleSetApplier, *Registry) {
	registry := NewRegistry()
	t.Cleanup(registry.DisableAll)
	return NewRuleSetApplier(registry, nil), registry
}

func (s *applierSuite) TestClonesDimensions() {
	registry := NewRegistry()
	tenant := NewDimension("tenant")
	dimensions := map[string]Dimension{"tenant": tenant}
	applier := NewRuleSetApplier(registry, dimensions)
	dimensions["tenant"] = NewDimension("other")
	value := map[string]any{
		"seed": 1,
		"rules": []any{map[string]any{
			"key": applierSwitch.Name(), "activationProbability": 1, "fireProbability": 1,
			"scope": map[string]any{"tenant": "acme"},
		}},
	}

	_, err := applier.Apply(value)
	s.NoError(err)
	s.True(applierSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
}

func (s *applierSuite) TestApplyInstallsAndReplacesRules() {
	applier, registry := newApplier(s.T())
	s.False(applierSwitch.Trip(s.Context(), registry))

	result, err := applier.Apply(applierValue(1, applierSwitch.Name(), 1))
	s.NoError(err)
	s.Equal(ApplyResult{Installed: true, Seed: 1, Rules: 1}, result)
	s.True(applierSwitch.Trip(s.Context(), registry))

	// The same value changes nothing, and a different one replaces the rules.
	result, err = applier.Apply(applierValue(1, applierSwitch.Name(), 1))
	s.NoError(err)
	s.Equal(ApplyResult{Seed: 1, Rules: 1}, result)
	result, err = applier.Apply(applierValue(1, applierSwitch.Name(), 0))
	s.NoError(err)
	s.True(result.Installed)
	s.False(applierSwitch.Trip(s.Context(), registry))
}

func (s *applierSuite) TestApplyOfAValueWithoutRules() {
	s.Run("removes the rules of the applier", func(s *applierSuite) {
		applier, registry := newApplier(s.T())
		_, err := applier.Apply(applierValue(1, applierSwitch.Name(), 1))
		s.NoError(err)

		result, err := applier.Apply(nil)
		s.NoError(err)
		s.Equal(ApplyResult{Removed: true, SeedGenerated: true}, result)
		s.False(applierSwitch.Trip(s.Context(), registry))
	})

	s.Run("leaves the rules of someone else", func(s *applierSuite) {
		applier, registry := newApplier(s.T())
		spec, err := DecodeRules(applierValue(1, applierSwitch.Name(), 1))
		s.NoError(err)
		own, err := spec.Resolve(nil, 0)
		s.NoError(err)
		s.NoError(registry.SetRules(own))

		result, err := applier.Apply(nil)
		s.NoError(err)
		s.Equal(ApplyResult{}, result)
		s.True(applierSwitch.Trip(s.Context(), registry))
		s.NoError(applier.Release())
		s.True(applierSwitch.Trip(s.Context(), registry))
	})
}

func (s *applierSuite) TestSeed() {
	applier, _ := newApplier(s.T())

	first, err := applier.Apply(applierValue(nil, applierSwitch.Name(), 1))
	s.NoError(err)
	s.True(first.SeedGenerated)

	// The seed is picked once, so a change of the rules keeps the draws of the rules that stay.
	second, err := applier.Apply(applierValue(nil, applierSwitch.Name(), 0.5))
	s.NoError(err)
	s.True(second.SeedGenerated)
	s.Equal(first.Seed, second.Seed)

	explicit, err := applier.Apply(applierValue(7, applierSwitch.Name(), 0.5))
	s.NoError(err)
	s.Equal(ApplyResult{Installed: true, Seed: 7, Rules: 1}, explicit)
}

func (s *applierSuite) TestInvalidValueKeepsThePreviousRules() {
	applier, registry := newApplier(s.T())
	_, err := applier.Apply(applierValue(1, applierSwitch.Name(), 1))
	s.NoError(err)

	_, err = applier.Apply(map[string]any{"rules": []any{map[string]any{"key": "no.such.key"}}})
	s.Error(err)
	_, err = applier.Apply("not rules")
	s.Error(err)
	s.True(applierSwitch.Trip(s.Context(), registry))
}

func (s *applierSuite) TestRelease() {
	s.Run("removes the rules of the applier", func(s *applierSuite) {
		applier, registry := newApplier(s.T())
		_, err := applier.Apply(applierValue(1, applierSwitch.Name(), 1))
		s.NoError(err)

		s.NoError(applier.Release())
		s.False(applierSwitch.Trip(s.Context(), registry))
		s.NoError(applier.Release())
	})

	s.Run("leaves rules that replaced the rules of the applier", func(s *applierSuite) {
		applier, registry := newApplier(s.T())
		_, err := applier.Apply(applierValue(1, applierSwitch.Name(), 1))
		s.NoError(err)
		spec, err := DecodeRules(applierValue(2, applierSwitch.Name(), 1))
		s.NoError(err)
		other, err := spec.Resolve(nil, 0)
		s.NoError(err)
		s.NoError(registry.SetRules(other))

		s.NoError(applier.Release())
		s.True(applierSwitch.Trip(s.Context(), registry))
	})
}
