package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

type tenantID string

func (s *scopeSuite) TestMatcherEqual() {
	byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
	s.True(byTenant.And(byRegion).Equal(byRegion.And(byTenant)))
	s.True(failpoint.AnyScope.Equal(failpoint.AnyScope.And(failpoint.AnyScope)))
}

func (s *scopeSuite) TestDimensionValuesAreComparedAsStrings() {
	tenant := failpoint.NewDimension("scope.tenant")
	registry := failpoint.NewRegistry()
	registry.Set(failpoint.New(testSwitch).On(), tenant.Matches(tenantID("acme")))

	for _, tc := range []struct {
		name  string
		value failpoint.ScopeValue
		want  bool
	}{
		{
			name:  "a string",
			value: tenant.Is("acme"),
			want:  true,
		},
		{
			name:  "a string-based type",
			value: tenant.Is(tenantID("acme")),
			want:  true,
		},
		{
			name:  "another value",
			value: tenant.Is(tenantID("globex")),
			want:  false,
		},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, testSwitch.Trip(registry, tc.value))
		})
	}
}
