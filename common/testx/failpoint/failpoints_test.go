package failpoint_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

var _ interface {
	RecordMisses()
	MissedScopes() ([]string, bool)
} = (*failpoint.SwitchFailpoint)(nil)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

func (s *failpointSuite) TestOnAndDisable() {
	fp := failpoint.New(testSwitch)
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionNone}, fp.State())

	s.Same(fp, fp.On(), "On returns the failpoint, so it chains")
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionOn}, fp.State())

	fp.Disable()
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionNone}, fp.State())
}

func (s *failpointSuite) TestTotalFires() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.False(testSwitch.Trip(registry), "a switch that is off does not trip")
	s.Zero(fp.TotalFires())

	fp.On()
	s.True(testSwitch.Trip(registry))
	s.True(testSwitch.Trip(registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(testSwitch.Trip(registry), "a switch that was disabled does not trip")
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
}

func (s *failpointSuite) TestTrip() {
	for _, tc := range []struct {
		name       string
		registered []failpoint.Matcher
		scope      failpoint.Scope
		want       bool
	}{
		{
			name: "not registered",
		},
		{
			name:       "registered for any scope",
			registered: []failpoint.Matcher{failpoint.AnyScope},
			want:       true,
		},
		{
			name:       "matching dimension",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("acme")},
			want:       true,
		},
		{
			name:       "any scope applies to a scope that nothing matches",
			registered: []failpoint.Matcher{failpoint.AnyScope, tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("globex")},
			want:       true,
		},
		{
			name:       "the value of the dimension differs",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
			scope:      failpoint.Scope{tenant.Is("globex")},
		},
		{
			name:       "another dimension with the same value",
			registered: []failpoint.Matcher{tenant.Matches("x")},
			scope:      failpoint.Scope{region.Is("x")},
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: []failpoint.Matcher{tenant.Matches("acme")},
		},
		{
			name:       "the matcher matches one of several pairs",
			registered: []failpoint.Matcher{region.Matches("eu")},
			scope:      failpoint.Scope{tenant.Is("acme"), region.Is("eu")},
			want:       true,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for _, matcher := range tc.registered {
				fp := failpoint.New(testSwitch)
				fp.On()
				registry.Set(fp, matcher)
			}
			s.Equal(tc.want, testSwitch.Trip(registry, tc.scope...))
		})
	}

	s.Run("a matching failpoint takes precedence even if it is off", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		anyScope := failpoint.New(testSwitch)
		anyScope.On()
		registry.Set(anyScope, failpoint.AnyScope)
		registry.Set(failpoint.New(testSwitch), tenant.Matches("acme"))

		s.False(testSwitch.Trip(registry, tenant.Is("acme")))
		s.True(testSwitch.Trip(registry, tenant.Is("globex")))
	})

	s.Run("ignores the failpoints of other keys", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		other := failpoint.New(failpoint.UndeclaredSwitch("test.other"))
		other.On()
		registry.Set(other, failpoint.AnyScope)

		s.False(testSwitch.Trip(registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.False(testSwitch.Trip(nil))
	})
}

func (s *failpointSuite) TestNewDimensionPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewDimension("") })
}

func (s *failpointSuite) TestRecordMisses() {
	registerFor := func(record bool) (*failpoint.Registry, *failpoint.SwitchFailpoint) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		if record {
			fp.RecordMisses()
		}
		registry.Set(fp, tenant.Matches("acme"))
		return registry, fp
	}
	missed := func(fp *failpoint.SwitchFailpoint) []string {
		scopes, _ := fp.MissedScopes()
		return scopes
	}

	s.Run("remembers the scopes that no registration applies to, once each, in order", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for _, id := range []string{"globex", "initech", "globex"} {
			s.False(testSwitch.Trip(registry, tenant.Is(id)))
		}
		s.False(testSwitch.Trip(registry))
		scopes, truncated := fp.MissedScopes()
		s.Equal([]string{"tenant=globex", "tenant=initech", "no scope"}, scopes)
		s.False(truncated)
	})

	s.Run("an execution that a registration applies to is not a miss", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
		s.Empty(missed(fp))
	})

	s.Run("a registration without a matcher applies to every scope", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
		s.True(testSwitch.Trip(registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})

	s.Run("keeps at most 8 scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 20 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.Equal("tenant=other-0", got[0])
		s.Equal("tenant=other-7", got[7])
		s.True(truncated, "more distinct scopes than it keeps")
	})

	s.Run("is not truncated at exactly 8 distinct scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 16 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i%8)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.False(truncated)
	})

	s.Run("records nothing unless asked", func(s *failpointSuite) {
		registry, fp := registerFor(false)
		s.False(testSwitch.Trip(registry, tenant.Is("globex")))
		s.Empty(missed(fp))
	})
}

// Not in failpointSuite because testing.AllocsPerRun cannot run in parallel with other tests.
//
//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestTripWithoutMatchDoesNotAllocate(t *testing.T) {
	other := failpoint.New(failpoint.UndeclaredSwitch("test.other"))
	other.On()
	populated := failpoint.NewRegistry()
	populated.Set(other, failpoint.AnyScope)

	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{name: "nil registry", registry: nil},
		{name: "empty registry", registry: failpoint.NewRegistry()},
		{name: "only other keys registered", registry: populated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_ = testSwitch.Trip(tc.registry, tenant.Is("acme"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
