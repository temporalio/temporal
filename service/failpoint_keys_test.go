package service_test

import (
	"errors"
	"testing"

	"go.temporal.io/server/common/testing/parallelsuite"
	_ "go.temporal.io/server/temporal" // Load the failpoint declarations of all server services.
	"go.temporal.io/testx/failpoint"
)

var exactOnlyKeys = []string{}

type failpointKeysSuite struct {
	parallelsuite.Suite[*failpointKeysSuite]
}

func TestFailpointKeysSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointKeysSuite{})
}

func (s *failpointKeysSuite) TestExactOnlyKeys() {
	var got []string
	for _, key := range failpoint.Keys() {
		if key.Class == failpoint.KeyClassExactOnly {
			got = append(got, key.Name)
		}
	}
	s.ElementsMatch(exactOnlyKeys, got)
}

func (s *failpointKeysSuite) TestWildcardRules() {
	registry := failpoint.NewRegistry()
	injected := errors.New("injected")
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{
		{Key: "*", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}}},
		{Key: "*", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{Errors: []error{injected}}}},
	}}))
	keys := failpoint.Keys()
	s.NotEmpty(keys)
	for _, key := range keys {
		s.Run(key.Name, func(s *failpointKeysSuite) {
			eligible := key.Class == failpoint.KeyClassWildcard
			switch key.Kind {
			case failpoint.KeyKindSwitch:
				s.Equal(eligible, key.Switch.Trip(registry))
			case failpoint.KeyKindFault:
				var want error
				if eligible {
					want = injected
				}
				s.ErrorIs(key.Fault.Fail(s.Context(), registry), want)
			default:
				s.FailNow("unexpected key kind", "%v", key.Kind)
			}
		})
	}
}
