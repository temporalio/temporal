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

func (s *keySuite) TestNewHookKey() {
	s.Equal("test.int", intKey.Name())
	s.Equal("test.int", intKey.String())
}

func (s *keySuite) TestNewFaultKey() {
	s.Equal("test.error", faultKey.Name())
	s.Equal("test.error", faultKey.String())
	s.Equal("test key", faultKey.Description())
}

func (s *keySuite) TestDeclaredKeyPanics() {
	for _, tc := range []struct {
		name        string
		key         string
		description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault key name", key: "test.error", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed"},
	} {
		s.Run(tc.name, func(s *keySuite) {
			s.Panics(func() { failpoint.NewSwitch(tc.key, tc.description) })
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}
