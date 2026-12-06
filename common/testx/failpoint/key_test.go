package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type keySuite struct {
	parallelsuite.Suite[*keySuite]
}

func TestKeySuite(t *testing.T) {
	parallelsuite.Run(t, &keySuite{})
}

func (s *keySuite) TestKey() {
	s.Equal("test.switch", testSwitch.Name())
	s.Equal("test.switch", testSwitch.String())
	s.Equal("test key", testSwitch.Description())
	s.Empty(failpoint.UndeclaredSwitch("test.undeclared").Description())
}

func (s *keySuite) TestFaultKey() {
	s.Equal([3]string{"test.fault", "test.fault", "test fault key"},
		[3]string{testFault.Name(), testFault.String(), testFault.Description()})
	s.Empty(failpoint.FaultKey{}.Description())
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault name", key: "test.fault", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed.fault"},
	} {
		s.Run(tc.name, func(s *keySuite) {
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestNewSwitchPanics() {
	s.Run("duplicate name", func(s *keySuite) {
		s.Panics(func() { failpoint.NewSwitch("test.switch", "test key") })
	})
	s.Run("empty name", func(s *keySuite) {
		s.Panics(func() { failpoint.NewSwitch("", "test key") })
	})
	s.Run("wildcard in the name", func(s *keySuite) {
		s.Panics(func() { failpoint.NewSwitch("test.*", "test key") })
	})
	s.Run("empty description", func(s *keySuite) {
		s.Panics(func() { failpoint.NewSwitch("test.undescribed", "") })
	})
}
