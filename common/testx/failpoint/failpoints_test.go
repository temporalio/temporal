package failpoint_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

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
			registered: []failpoint.Matcher{tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t1")},
			want:       true,
		},
		{
			name:       "any scope applies to a scope that nothing matches",
			registered: []failpoint.Matcher{failpoint.AnyScope, tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t2")},
			want:       true,
		},
		{
			name:       "the value of the dimension differs",
			registered: []failpoint.Matcher{tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t2")},
		},
		{
			name:       "another dimension with the same value",
			registered: []failpoint.Matcher{tenant.Matches("x")},
			scope:      failpoint.Scope{region.Is("x")},
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: []failpoint.Matcher{tenant.Matches("t1")},
		},
		{
			name:       "the matcher matches one of several pairs",
			registered: []failpoint.Matcher{region.Matches("eu")},
			scope:      failpoint.Scope{tenant.Is("t1"), region.Is("eu")},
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
		registry.Set(failpoint.New(testSwitch), tenant.Matches("t1"))

		s.False(testSwitch.Trip(registry, tenant.Is("t1")))
		s.True(testSwitch.Trip(registry, tenant.Is("t2")))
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

// Not in failpointSuite because testing.AllocsPerRun cannot run in parallel with other tests.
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
				_ = testSwitch.Trip(tc.registry, tenant.Is("t1"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
