package tests

import (
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/parallelsuite"
)

func init() {
	testcore.ConfigureFunctionalTestSharding("go.temporal.io/server/tests")
	parallelsuite.ConfigureSharding(testcore.FunctionalTestShard)
}
