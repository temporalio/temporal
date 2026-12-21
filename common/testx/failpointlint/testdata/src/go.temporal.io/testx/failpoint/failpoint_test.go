package failpoint

import "testing"

func TestDeclareWithinFailpoint(t *testing.T) {
	NewSwitch("failpoint.internal", "in-package test")
}
