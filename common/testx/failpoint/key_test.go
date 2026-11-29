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
	scoped := errorKey.ForScope("ns-1")
	s.Equal("test.error", errorKey.Name())
	s.Empty(errorKey.Scope())
	s.Equal("test.error", errorKey.String())
	s.Equal("test.error", scoped.Name())
	s.Equal("ns-1", scoped.Scope())
	s.Equal("test.error@ns-1", scoped.String())
	s.NotEqual(errorKey, scoped)
}

func (s *keySuite) TestKeyComparableForNonComparableType() {
	k := failpoint.UndeclaredKey[func()]("test.func")
	m := map[failpoint.Key[func()]]int{k: 1}
	s.Equal(1, m[k])
	s.NotEqual(k, k.ForScope("s"))
}

func (s *keySuite) TestNewKeyPanicsOnDuplicateName() {
	s.Panics(func() { failpoint.NewKey[error]("test.error", "test key") })
}

func (s *keySuite) TestNewKeyPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewKey[error]("", "test key") })
}

func (s *keySuite) TestNewKeyPanicsOnEmptyDescription() {
	s.Panics(func() { failpoint.NewKey[error]("test.undescribed", "") })
}

func (s *keySuite) TestDescription() {
	s.Equal("test key", errorKey.Description())
	s.Equal("test key", errorKey.ForScope("ns-1").Description())
	s.Empty(failpoint.UndeclaredKey[error]("test.undeclared").Description())
}
