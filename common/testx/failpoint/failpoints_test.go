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

func (s *failpointSuite) TestOn() {
	fp := failpoint.New[int](intKey)
	s.Equal(failpoint.State{Key: intKey, Action: failpoint.ActionNone}, fp.State())

	fp.On()
	s.Equal(failpoint.State{Key: intKey, Action: failpoint.ActionOn}, fp.State())
}

func (s *failpointSuite) TestDisable() {
	fp := failpoint.New[int](intKey)
	fp.On()
	fp.Disable()
	s.Equal(failpoint.State{Key: intKey, Action: failpoint.ActionNone}, fp.State())
}

func (s *failpointSuite) TestTotalFires() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New[int](intKey)
	registry.Set(fp)

	s.False(intKey.Trip(registry))
	s.Zero(fp.TotalFires(), "a failpoint that is off doesn't fire")

	fp.On()
	s.True(intKey.Trip(registry))
	s.True(intKey.Trip(registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(intKey.Trip(registry))
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
}

func (s *failpointSuite) TestTrip() {
	for _, tc := range []struct {
		name       string
		registered []failpoint.Key[int]
		key        failpoint.Key[int]
		want       bool
	}{
		{
			name: "not registered",
			key:  intKey,
			want: false,
		},
		{
			name:       "unscoped",
			registered: []failpoint.Key[int]{intKey},
			key:        intKey,
			want:       true,
		},
		{
			name:       "scoped",
			registered: []failpoint.Key[int]{intKey.ForScope("ns-1")},
			key:        intKey.ForScope("ns-1"),
			want:       true,
		},
		{
			name:       "scoped key falls back to unscoped",
			registered: []failpoint.Key[int]{intKey},
			key:        intKey.ForScope("ns-1"),
			want:       true,
		},
		{
			name:       "other scope does not fire",
			registered: []failpoint.Key[int]{intKey.ForScope("ns-1")},
			key:        intKey.ForScope("ns-2"),
			want:       false,
		},
		{
			name:       "unscoped key does not see scoped failpoints",
			registered: []failpoint.Key[int]{intKey.ForScope("ns-1")},
			key:        intKey,
			want:       false,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			s.Equal(tc.want, tc.key.Trip(newRegistry(tc.registered...)))
		})
	}

	s.Run("scoped failpoint takes precedence over unscoped", func(s *failpointSuite) {
		registry := newRegistry(intKey)
		scoped := failpoint.New[int](intKey.ForScope("ns-1"))
		registry.Set(scoped) // off
		s.False(intKey.ForScope("ns-1").Trip(registry))
		s.True(intKey.Trip(registry))
	})

	s.Run("off", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New[int](intKey)
		registry.Set(fp)
		s.False(intKey.Trip(registry))

		fp.On()
		s.True(intKey.Trip(registry))

		fp.Disable()
		s.False(intKey.Trip(registry))
	})

	s.Run("ignores a failpoint of another type", func(s *failpointSuite) {
		// Typed keys keep this from happening by accident: the two keys have the same name.
		registry := failpoint.NewRegistry()
		fp := failpoint.New(failpoint.UndeclaredKey[int]("same.name"))
		fp.On()
		registry.Set(fp)

		s.False(failpoint.UndeclaredKey[error]("same.name").Trip(registry))
		s.True(failpoint.UndeclaredKey[int]("same.name").Trip(registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.False(errorKey.Trip(nil))
	})
}

// Not in failpointSuite because testing.AllocsPerRun cannot run in parallel with other tests.
func TestExecuteInertDoesNotAllocate(t *testing.T) {
	key := intKey.ForScope("ns")
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{name: "nil registry", registry: nil},
		{name: "empty registry", registry: failpoint.NewRegistry()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_ = key.Trip(tc.registry)
			})
			require.Zero(t, allocs)
		})
	}
}
