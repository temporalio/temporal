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
	byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
	byZone := failpoint.NewDimension("zone").Matches("z1")
	byCluster := failpoint.NewDimension("cluster").Matches("c1")
	tenantRegion := byTenant.And(byRegion)
	fourPairs := tenantRegion.And(byZone).And(byCluster)

	for _, tc := range []struct {
		name              string
		left, right, want failpoint.Matcher
	}{
		{"any scope on the left", failpoint.AnyScope, byTenant, byTenant},
		{"any scope on the right", byTenant, failpoint.AnyScope, byTenant},
		{"two any scopes", failpoint.AnyScope, failpoint.AnyScope, failpoint.AnyScope},
		{"order of operands does not matter", byRegion, byTenant, tenantRegion},
		{"two pairs in each operand", tenantRegion, byZone.And(byCluster), fourPairs},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, tc.left.And(tc.right))
		})
	}

	for _, tc := range []struct {
		name        string
		left, right failpoint.Matcher
	}{
		{"repeated dimension with a different value", byTenant, tenant.Matches("globex")},
		{"repeated dimension with the same value", byTenant, byTenant},
		{"more than four pairs", fourPairs, failpoint.NewDimension("method").Matches("Get")},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Panics(func() { tc.left.And(tc.right) })
		})
	}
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
