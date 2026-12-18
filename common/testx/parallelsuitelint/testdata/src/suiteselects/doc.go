package suiteselects

import "go.temporal.io/testx/parallelsuite"

type selectSuite struct {
	parallelsuite.Suite[*selectSuite]
}
