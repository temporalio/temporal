package failpoint_test

import "go.temporal.io/testx/failpoint"

// Declarations shared by the tests in this package. NewSwitch rejects duplicate names, so each
// key is declared once.
var (
	testSwitch    = failpoint.NewSwitch("test.switch", "test key")
	testFault     = failpoint.NewFaultKey("test.fault", "test fault key")
	scopeSwitch   = failpoint.NewSwitch("scope.a", "test key")
	noChaosSwitch = failpoint.NewSwitch("test.only", "test key", failpoint.NoChaos)

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
)
