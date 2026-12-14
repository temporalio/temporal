package failpoint_test

import (
	"errors"
	"fmt"

	"go.temporal.io/testx/failpoint"
)

var errWrapperDecl = failpoint.DeclareError("wrapper.rule", errors.New("the error of a rule"))

func (s *wrapperSuite) TestWrapperRules() {
	s.Run("a rule can fire either key, and a pattern both", func(s *wrapperSuite) {
		for _, tc := range []struct {
			name          string
			key           string
			disableBefore bool
			runs          int
		}{
			{name: "exact before", key: "test.wrapper.before", runs: 0},
			{name: "exact after", key: "test.wrapper.after", runs: 1},
			{name: "wildcard before", key: "test.wrapper.*", runs: 0},
			{name: "wildcard after", key: "test.wrapper.*", disableBefore: true, runs: 1},
		} {
			s.Run(tc.name, func(s *wrapperSuite) {
				registry := failpoint.NewRegistry()
				s.NoError(registry.SetRules(wrapperRules(tc.key)))
				if tc.disableBefore {
					before := failpoint.New(testWrapper.Before())
					before.Disable()
					registry.Set(before, failpoint.AnyScope)
				}
				var runs int
				_, err := testWrapper.Wrap(s.Context(), registry, nil, counted(&runs, 7, nil))
				s.Equal([2]any{errWrapperDecl, tc.runs}, [2]any{err, runs})
			})
		}
	})
}

func (s *wrapperSuite) TestWrapperRuleDiagnostic() {
	for _, wrapper := range []failpoint.Wrapper{testWrapper, exactOnlyWrapper} {
		s.Run(wrapper.Name(), func(s *wrapperSuite) {
			name := wrapper.Name()
			err := failpoint.NewRegistry().SetRules(wrapperRules(name))
			s.EqualError(err, fmt.Sprintf(`rules[0] (key %q): key %q names a wrapper; use %q or %q`,
				name, name, name+".before", name+".after"))
		})
	}
}

func (s *wrapperSuite) TestExactOnlyWrapper() {
	for _, tc := range []struct {
		name string
		key  string
		err  error
		runs int
	}{
		{name: "wildcard skips both keys", key: "wrapper.exactonly.*", runs: 1},
		{name: "exact before", key: "wrapper.exactonly.before", err: errWrapperDecl, runs: 0},
		{name: "exact after", key: "wrapper.exactonly.after", err: errWrapperDecl, runs: 1},
	} {
		s.Run(tc.name, func(s *wrapperSuite) {
			registry := failpoint.NewRegistry()
			s.NoError(registry.SetRules(wrapperRules(tc.key)))
			var runs int
			_, err := exactOnlyWrapper.Wrap(s.Context(), registry, nil, counted(&runs, 7, nil))
			s.Equal([2]any{tc.err, tc.runs}, [2]any{err, runs})
		})
	}
}

func wrapperRules(key string) failpoint.RuleSet {
	return failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{
		Key:                   failpoint.KeyPattern(key),
		ActivationProbability: 1,
		FireProbability:       1,
		Faults:                []failpoint.Fault{fault(1, errWrapperDecl)},
	}}}
}
