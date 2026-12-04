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

func (s *scopeSuite) TestDimensionValuesAreComparedAsStrings() {
	tenant := failpoint.NewDimension("scope.tenant")
	registry := failpoint.NewRegistry()
	registry.Set(failpoint.New(testSwitch).On(), tenant.Matches(tenantID("a")))

	for _, tc := range []struct {
		name  string
		value failpoint.ScopeValue
		want  bool
	}{
		{
			name:  "a string",
			value: tenant.Is("a"),
			want:  true,
		},
		{
			name:  "a string-based type",
			value: tenant.Is(tenantID("a")),
			want:  true,
		},
		{
			name:  "another value",
			value: tenant.Is(tenantID("b")),
			want:  false,
		},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, testSwitch.Trip(registry, tc.value))
		})
	}
}

func (s *scopeSuite) TestZeroDimensionMatchesAnyScope() {
	s.Equal(failpoint.AnyScope, (failpoint.Dimension{}).Matches("x"))
}

func (s *scopeSuite) TestMatcherAnd() {
	both := tenant.Matches("acme").And(region.Matches("eu"))
	zone := failpoint.NewDimension("zone")

	s.Run("any scope is the identity", func(s *scopeSuite) {
		s.Equal(tenant.Matches("acme"), failpoint.AnyScope.And(tenant.Matches("acme")))
		s.Equal(tenant.Matches("acme"), tenant.Matches("acme").And(failpoint.AnyScope))
		s.Equal(failpoint.AnyScope, failpoint.AnyScope.And(failpoint.AnyScope))
	})

	s.Run("the order of the operands does not matter", func(s *scopeSuite) {
		s.Equal(both, region.Matches("eu").And(tenant.Matches("acme")))
	})

	s.Run("both pairs of the right operand are included", func(s *scopeSuite) {
		byZone := zone.Matches("z1")
		byCluster := failpoint.NewDimension("cluster").Matches("c1")
		//nolint:testifylint // Registration identity uses Go equality.
		s.True(both.And(byZone.And(byCluster)) == both.And(byZone).And(byCluster))
	})

	s.Run("a dimension twice panics", func(s *scopeSuite) {
		s.Panics(func() { tenant.Matches("acme").And(tenant.Matches("globex")) })
		s.Panics(func() { tenant.Matches("acme").And(tenant.Matches("acme")) })
	})

	s.Run("more than four pairs panics", func(s *scopeSuite) {
		four := tenant.Matches("a").And(region.Matches("a")).And(zone.Matches("a")).And(failpoint.NewDimension("scope.d").Matches("a"))
		s.Panics(func() { four.And(failpoint.NewDimension("scope.e").Matches("a")) })
	})
}

func (s *scopeSuite) TestMatcherString() {
	for _, tc := range []struct {
		name    string
		matcher failpoint.Matcher
		want    string
	}{
		{name: "any scope", matcher: failpoint.AnyScope, want: "any scope"},
		{name: "one pair", matcher: tenant.Matches("acme"), want: "tenant=acme"},
		{name: "two pairs", matcher: tenant.Matches("acme").And(region.Matches("eu")), want: "region=eu and tenant=acme"},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, tc.matcher.String())
		})
	}
}
