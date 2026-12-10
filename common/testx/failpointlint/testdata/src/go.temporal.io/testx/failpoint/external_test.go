package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
)

func TestDeclareFromExternalTest(t *testing.T) {
	failpoint.NewFaultKey("failpoint.external", "external test")
}
