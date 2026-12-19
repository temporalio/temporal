package failpoint_test

import (
	"context"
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

func (s *scopeSuite) TestContextScope() {
	type contextKey struct{}
	ctx := context.WithValue(s.Context(), contextKey{}, "unrelated")
	s.Nil(failpoint.ScopeFrom(ctx))
	s.Same(ctx, failpoint.WithScope(ctx))

	values := failpoint.Scope{tenant.Is("globex"), region.Is("eu"), tenant.Is("acme")}
	parent := failpoint.WithScope(ctx, values...)
	values[1] = region.Is("us")
	got := failpoint.ScopeFrom(parent)
	s.Equal(failpoint.Scope{region.Is("eu"), tenant.Is("acme")}, got)
	got[0] = region.Is("us")

	child := failpoint.WithScope(parent, tenant.Is("initech"))
	s.Equal(failpoint.Scope{region.Is("eu"), tenant.Is("initech")}, failpoint.ScopeFrom(child))
	s.Equal(failpoint.Scope{region.Is("eu"), tenant.Is("acme")}, failpoint.ScopeFrom(parent))
	s.Equal("unrelated", child.Value(contextKey{}))
}

func (s *scopeSuite) TestMatcherEqual() {
	byTenant, byRegion := tenant.Matches("acme"), region.Matches("eu")
	s.True(byTenant.And(byRegion).Equal(byRegion.And(byTenant)))
	s.True(failpoint.AnyScope.Equal(failpoint.AnyScope.And(failpoint.AnyScope)))
}

func (s *scopeSuite) TestLastExplicitValueWins() {
	registry := failpoint.NewRegistry()
	registry.Set(failpoint.New(testSwitch).On(), tenant.Matches("last"))
	registry.Set(failpoint.New(testSwitch), tenant.Matches("first"))
	explicit := failpoint.Scope{tenant.Is("first"), tenant.Is("last")}
	ctx := s.Context()
	s.True(testSwitch.Trip(ctx, registry, explicit...))
	s.True(testSwitch.Trip(failpoint.WithScope(ctx, region.Is("eu")), registry, explicit...))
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
			s.Equal(tc.want, testSwitch.Trip(s.Context(), registry, tc.value))
		})
	}
}
