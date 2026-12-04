package failpoint_test

import "go.temporal.io/testx/failpoint"

// Declare shared keys once to avoid duplicate-name panics.
var (
	testSwitch    = failpoint.NewSwitch("test.switch", "test key")
	scopeSwitch   = failpoint.NewSwitch("scope.a", "test key")
	noChaosSwitch = failpoint.NewSwitch("test.only", "test key", failpoint.NoChaos)
	intKey        = failpoint.NewKey[int]("test.int", "test key")
	errorKey      = failpoint.NewKey[error]("test.error", "test key")

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
)
