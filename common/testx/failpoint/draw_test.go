package failpoint_test

import (
	"math"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type drawSuite struct {
	parallelsuite.Suite[*drawSuite]
}

func TestDrawSuite(t *testing.T) {
	parallelsuite.Run(t, &drawSuite{})
}

func (s *drawSuite) TestPick() {
	alternatives := []string{"a", "b", "c", "d"}

	s.Run("is a function of the seed and the name", func(s *drawSuite) {
		for _, name := range []string{"x", "y", "z"} {
			v1, ok1 := failpoint.Pick(11, name, 1, alternatives...)
			v2, ok2 := failpoint.Pick(11, name, 1, alternatives...)
			s.True(ok1)
			s.True(ok2)
			s.Equal(v1, v2)
		}
		picked := map[string]bool{}
		for i := range 100 {
			v, _ := failpoint.Pick(uint64(i), "x", 1, alternatives...)
			picked[v] = true
		}
		s.Len(picked, len(alternatives), "every alternative is picked for some seed")
	})

	s.Run("activation", func(s *drawSuite) {
		_, ok := failpoint.Pick(11, "x", 0, alternatives...)
		s.False(ok)
		_, ok = failpoint.Pick(11, "x", math.NaN(), alternatives...)
		s.False(ok)
		v, ok := failpoint.Pick[string](11, "x", 1)
		s.False(ok)
		s.Empty(v)
	})
}
