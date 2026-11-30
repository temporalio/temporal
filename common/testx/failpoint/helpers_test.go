package failpoint_test

import "go.temporal.io/testx/failpoint"

// Declarations shared by the tests in this package. NewSwitch rejects duplicate names, so each
// key is declared once.
var (
	testSwitch = failpoint.NewSwitch("test.switch", "test key")

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
)
