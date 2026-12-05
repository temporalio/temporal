package failpoint_test

import "go.temporal.io/testx/failpoint"

// Declare shared keys once to avoid duplicate-name panics.
var (
	testSwitch    = failpoint.NewSwitch("test.switch", "test key")
	scopeSwitch   = failpoint.NewSwitch("scope.a", "test key")
	noChaosSwitch = failpoint.NewSwitch("test.only", "test key", failpoint.NoChaos)
	faultKey      = failpoint.NewFaultKey("test.error", "test key")

	intKey = failpoint.NewHookKey[int]("test.int")

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
)
