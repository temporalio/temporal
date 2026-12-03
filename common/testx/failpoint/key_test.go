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

func (s *keySuite) TestNewKey() {
	s.Equal("test.int", intKey.Name())
	s.Equal("test.int", intKey.String())
	s.Equal("test key", intKey.Description())
	s.Panics(func() { failpoint.NewKey[int]("test.int", "test key") }, "a value key and a switch share the names")
	s.Panics(func() { failpoint.NewKey[int]("test.switch", "test key") })
	s.Panics(func() { failpoint.NewKey[int]("test.int2.*", "test key") })
	s.Panics(func() { failpoint.NewKey[int]("test.undescribed", "") })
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
