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

func (s *keySuite) TestSwitch() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.switch", "test.switch", "test key"},
			[3]string{testSwitch.Name(), testSwitch.String(), testSwitch.Description()})
		s.Empty(failpoint.UndeclaredSwitch("test.undeclared").Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate name", key: "test.switch", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewSwitch(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestFaultKey() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.fault", "test.fault", "test fault key"},
			[3]string{testFault.Name(), testFault.String(), testFault.Description()})
		s.Empty(failpoint.FaultKey{}.Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault name", key: "test.fault", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed.fault"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}
