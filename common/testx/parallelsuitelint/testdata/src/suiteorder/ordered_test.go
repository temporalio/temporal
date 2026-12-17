package suiteorder

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type orderedSuite struct {
	parallelsuite.Suite[*orderedSuite]
}

func TestOrderedSuite(t *testing.T) { parallelsuite.Run(t, &orderedSuite{}) }

func (s *orderedSuite) TestOne() {}

func (s *orderedSuite) helper() {}
