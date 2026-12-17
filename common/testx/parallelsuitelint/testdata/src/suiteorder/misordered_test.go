package suiteorder

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

func (s *lateTypeSuite) TestBeforeType() {} // want "declare the suite type before its Test function and methods"

func TestLateTypeSuite(t *testing.T) { parallelsuite.Run(t, &lateTypeSuite{}) } // want "declare the suite type before its Test function and methods"

type lateTypeSuite struct {
	parallelsuite.Suite[*lateTypeSuite]
}

type methodFirstSuite struct {
	parallelsuite.Suite[*methodFirstSuite]
}

func (s *methodFirstSuite) TestBeforeEntrypoint() {} // want "declare the Test function of the suite before its methods"

func TestMethodFirstSuite(t *testing.T) { parallelsuite.Run(t, &methodFirstSuite{}) }

type twoEntrypointsSuite struct {
	parallelsuite.Suite[*twoEntrypointsSuite]
}

func (s *twoEntrypointsSuite) TestBeforeBoth() {} // want "declare the Test function of the suite before its methods"

func TestTwoEntrypointsFirst(t *testing.T) { parallelsuite.Run(t, &twoEntrypointsSuite{}) }

func TestTwoEntrypointsSecond(t *testing.T) { parallelsuite.Run(t, &twoEntrypointsSuite{}) }
