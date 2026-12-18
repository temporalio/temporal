package a

import (
	"testing"

	"go.temporal.io/testx/failpoint"
)

func TestUnguardedInTest(t *testing.T) {
	var r *failpoint.Registry
	sw.Trip(t.Context(), r)
}

var testSwitch = failpoint.NewSwitch("a.test", "test package initializer")

func TestDeclare(t *testing.T) {
	t.Run("subtest", func(t *testing.T) {
		failpoint.NewSwitch("a.subtest", "inside a subtest") // want `declare failpoint keys at package level`
	})
	failpoint.NewSwitch("a.suppressed", "intentional local declaration") //nolint:failpointlint // Exercise registration in this test.
	//nolint:failpointlint // Exercise fault registration in this test.
	failpoint.NewFaultKey("a.suppressed_fault", "intentional local declaration")
	// want +1 `declare failpoint keys at package level`
	failpoint.NewSwitch("a.unsuppressed", "no suppression reason") //nolint:failpointlint
}
