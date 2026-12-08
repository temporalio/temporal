package a

import (
	"testing"

	"go.temporal.io/testx/failpoint"
)

func TestUnguardedInTest(t *testing.T) {
	var r *failpoint.Registry
	sw.Trip(r)
}
